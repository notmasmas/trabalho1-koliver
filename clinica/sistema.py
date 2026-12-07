"""
sistema.py - Lançador do sistema completo (Entrega 2).

Cria os canais de comunicação entre processos e dispara:

    1  processo  Servidor
    N  processos Secretária        (N >= 3)
    1  processo  Terminal
    5  processos Front End Médico  (um por médico)
    1  processo  Front End Plantonista

                 fila_requisicoes (Queue)
    Secretária_i ───(AGENDAR X,Y)──────▶ ┐
    Terminal     ───(CONSULTAR X,D)────▶ ┴─▶ Servidor
    Secretária_i ◀──pipe de sessão i───▶     Servidor
    Terminal     ◀──pipe de resposta──▶      Servidor
    FE Médico_k  ──(PRONTO/TERMINEI)──▶ Terminal ──(PACIENTE)──▶ FE Médico_k
    FE Plantonista ── idem ──────────▶ Terminal ── idem ──────▶ FE Plantonista

Usa o contexto "spawn" do multiprocessing: cada processo começa um
interpretador novo (funciona igual no Linux e no Windows e evita problemas
do tkinter com fork).

Uso:
    python sistema.py                       # todos os programas com janela
    python sistema.py --intervalo 3 --chegadas 30 --pedidos 5
    python sistema.py --sem-gui --duracao 40 --chegadas 40 --pedidos 6
"""

import argparse
import multiprocessing as mp
import time
from multiprocessing.connection import wait

from clinica.frontends import medico as frontend_medico
from clinica.frontends import plantonista as frontend_plantonista
from clinica.infra import config
from clinica.infra import protocolo as P
from clinica.secretaria import secretaria
from clinica.servidor import agenda as agenda_mod
from clinica.servidor import servidor
from clinica.terminal import main as terminal


def montar(args):
    """Cria canais e processos. Devolve (fila, processos, conexoes_do_pai)."""
    ctx = mp.get_context("spawn")
    fila = ctx.Queue()
    dia = ctx.Value("i", config.DIA_CORRENTE)    # Terminal avança, Servidor lê
    pai = []                                   # pontas que o pai deve fechar

    def pipe(duplex=True):
        a, b = ctx.Pipe(duplex)
        pai.extend((a, b))
        return a, b

    # ---- Servidor <-> clientes (um pipe por cliente) ----
    # Posição das janelas: cascata (cada uma deslocada da anterior).
    proxima = iter((40 + 45 * k, 30 + 35 * k) for k in range(100))

    conns_servidor, procs = {}, []
    for i in range(1, args.secretarias + 1):
        lado_srv, lado_sec = pipe()
        conns_servidor[P.id_secretaria(i)] = lado_srv
        procs.append(ctx.Process(
            target=secretaria.executar, name=f"Secretaria{i}",
            args=(i, fila, lado_sec, config.MEDICOS, not args.sem_gui,
                  args.auto, args.pedidos),
            kwargs={"pos": next(proxima)}))
    srv_term, term_srv = pipe()
    conns_servidor[P.ID_TERMINAL] = srv_term

    # ---- Terminal <-> Front Ends (dois pipes simplex por FE) ----
    conexoes_fe = {"medicos": {}, "plantonista": None}
    for m in config.MEDICOS:
        ok_rx, ok_tx = pipe(False)             # FE escreve, Terminal lê
        pac_rx, pac_tx = pipe(False)           # Terminal escreve, FE lê
        conexoes_fe["medicos"][m] = (ok_rx, pac_tx)
        procs.append(ctx.Process(target=frontend_medico.executar, name=f"FE-{m}",
                                 args=(m, ok_tx, pac_rx, not args.sem_gui),
                                 kwargs={"pos": next(proxima)}))
    ok_rx, ok_tx = pipe(False)
    pac_rx, pac_tx = pipe(False)
    conexoes_fe["plantonista"] = (ok_rx, pac_tx)
    procs.append(ctx.Process(target=frontend_plantonista.executar,
                             name="FE-Plantonista",
                             args=(ok_tx, pac_rx, not args.sem_gui),
                             kwargs={"pos": next(proxima)}))

    # ---- Servidor e Terminal ----
    p_srv = ctx.Process(target=servidor.executar, name="Servidor",
                        args=(fila, conns_servidor, args.agenda,
                              args.persistencia, not args.sem_gui),
                        kwargs={"pos": next(proxima), "dia_compartilhado": dia})
    nomes = agenda_mod.pacientes_do_dia(args.agenda, config.MEDICOS, config.DIA_CORRENTE)
    p_term = ctx.Process(target=terminal.executar_integrado, name="Terminal",
                         args=(fila, term_srv, conexoes_fe, args.intervalo, args.n,
                               not args.sem_gui, args.duracao, args.chegadas, nomes),
                         kwargs={"pos": next(proxima), "dia_compartilhado": dia})
    return fila, p_srv, p_term, procs, pai, dia


def main():
    ap = argparse.ArgumentParser(description="Sistema de Agendamento e Atendimento "
                                             "em Clínica (todos os programas)")
    ap.add_argument("--intervalo", type=float, default=config.INTERVALO_TICK,
                    help="segundos reais por hora da clínica (tick)")
    ap.add_argument("--n", type=int, default=config.N_PROPORCAO,
                    help="proporção N:1 do escalonador")
    ap.add_argument("--secretarias", type=int, default=config.NUM_SECRETARIAS)
    ap.add_argument("--agenda", default=config.ARQUIVO_AGENDA)
    ap.add_argument("--nova-agenda", action="store_true",
                    help="regera o arquivo de agenda de exemplo antes de iniciar")
    ap.add_argument("--persistencia", type=float, default=config.INTERVALO_PERSISTENCIA,
                    help="segundos entre gravações da agenda")
    ap.add_argument("--chegadas", type=int, default=0,
                    help="pacientes aleatórios gerados no Terminal ao iniciar")
    ap.add_argument("--pedidos", type=int, default=0,
                    help="pedidos aleatórios gerados por cada secretária")
    ap.add_argument("--auto", action="store_true",
                    help="secretárias respondem às propostas automaticamente")
    ap.add_argument("--sem-gui", action="store_true",
                    help="roda tudo sem janelas (log no terminal)")
    ap.add_argument("--duracao", type=float, default=0,
                    help="encerra o sistema após N segundos (0 = até fechar o Terminal)")
    args = ap.parse_args()
    if args.secretarias < 3:
        ap.error("são necessárias pelo menos 3 secretárias")
    if args.sem_gui and args.duracao <= 0:
        args.duracao = 60

    agenda_mod.garantir_arquivo(args.agenda, config.MEDICOS, regenerar=args.nova_agenda)
    fila, p_srv, p_term, outros, conns_pai, dia = montar(args)

    p_srv.start()
    for p in outros:
        p.start()
    p_term.start()
    # O pai não usa os pipes: fecha suas cópias. Assim, quando um processo
    # termina, o outro lado recebe EOF (em vez de esperar para sempre).
    for c in conns_pai:
        c.close()
    print(f"Sistema iniciado: servidor, terminal, {args.secretarias} secretárias, "
          f"{len(config.MEDICOS)} médicos e 1 plantonista "
          f"({1 + 1 + len(outros)} processos).", flush=True)

    try:
        # Dorme até o Terminal ou o Servidor terminar (janela fechada / duração).
        wait([p_term.sentinel, p_srv.sentinel])
    except KeyboardInterrupt:
        pass
    finally:
        encerrar(fila, p_srv, p_term, outros)


def encerrar(fila, p_srv, p_term, outros):
    print("Encerrando o sistema...", flush=True)
    if p_term.is_alive():
        p_term.terminate()
    p_term.join(3)
    if p_srv.is_alive():
        fila.put((P.ENCERRAR,))          # o servidor grava a agenda e sai
    p_srv.join()
    prazo = time.time() + 3              # FEs saem sozinhos ao receber FIM/EOF
    for p in outros:
        p.join(max(0.1, prazo - time.time()))
    for p in outros:
        if p.is_alive():
            p.terminate()
            p.join(1)
    print("Sistema encerrado.", flush=True)


if __name__ == "__main__":
    main()
