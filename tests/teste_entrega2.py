"""
teste_entrega2.py - Testes da Entrega 2 (Servidor, Secretárias, Front Ends
e integração). Rode com:   python -m tests.teste_entrega2

  1. Multilista sob concorrência: muitas threads reservando no MESMO
     médico nunca recebem o mesmo horário; médicos diferentes em paralelo.
  2. Reserva: uma secretária que demora a responder NÃO trava as outras
     (elas recebem o próximo horário) e uma recusa libera o horário.
  3. Persistência: gravar e recarregar o arquivo devolve a mesma agenda.
  4. Consulta do Terminal: (X, D) -> (Y, horário) só para consultas
     confirmadas no dia D.
  5. Sistema completo (11 processos, sem janelas): nenhum horário
     duplicado no arquivo final, todo AGENDADO das secretárias está no
     arquivo e todo paciente chamado pelo Terminal foi atendido pelo FE.
  6. Encerramento: cancela propostas abertas e aguarda as confirmações
     já em andamento antes de gravar a agenda final.
  7. Virada do dia: limpa as filas, aguarda os atendimentos e avança
     a data do Terminal e do Servidor sem perder consultas da agenda.
  8. Chegada: revalida o horário na admissão e preserva a fila após as 17h.
"""

import datetime as dt
import multiprocessing as mp
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import ExitStack
from queue import Queue
from unittest.mock import patch

from clinica.infra import config
from clinica.infra import protocolo as P
from clinica.infra.integracao import ClienteServidor
from clinica.servidor import agenda as agenda_mod
from clinica.servidor.servidor import Servidor
from clinica.terminal.main import Sistema

MEDICOS = config.MEDICOS


def nova_agenda():
    return agenda_mod.Agenda(MEDICOS, dt.date(2026, 12, 2))


# ---------------------------------------------------------------- 1
def teste_concorrencia_multilista():
    ag = nova_agenda()
    barreira = threading.Barrier(40)
    resultados, mtx = [], threading.Lock()

    def worker(i):
        medico = MEDICOS[0] if i < 30 else MEDICOS[i % 5]
        barreira.wait()                         # todas largam juntas
        for k in range(25):
            no = ag.reservar_primeiro_livre(medico, f"p{i}-{k}", 2)
            if k % 3 == 0:
                ag.cancelar(medico, no)         # algumas desistem
            else:
                ag.confirmar(medico, no)
                with mtx:
                    resultados.append((medico, no.dia, no.horario))

    ts = [threading.Thread(target=worker, args=(i,)) for i in range(40)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    assert len(resultados) == len(set(resultados)), "horário atribuído duas vezes!"
    snap = dict(ag.snapshot())
    for medico, itens in snap.items():
        chaves = [(d, h) for d, h, _, _ in itens]
        assert chaves == sorted(chaves), "sub-lista fora de ordem"
        assert len(chaves) == len(set(chaves))
        assert all(d >= 2 for d, _ in chaves), "agendou antes de D+1"
    n = len(snap[MEDICOS[0]])
    print(f"[OK] multilista: {len(resultados)} agendamentos concorrentes "
          f"(30 threads no mesmo médico -> {n} horários distintos e ordenados)")


# ---------------------------------------------------------------- 2/4
class _Cliente:
    """Faz o papel de uma secretária, falando com o Servidor pelo pipe."""

    def __init__(self, srv_conns, fila, nome):
        a, b = mp.Pipe()
        srv_conns[nome] = a
        self.conn, self.fila, self.nome = b, fila, nome

    def pedir(self, paciente, medico):
        self.fila.put((P.AGENDAR, self.nome, paciente, medico))
        assert self.conn.poll(5), "servidor não respondeu ao pedido"
        return self.conn.recv()


def teste_reserva_e_consulta():
    ag = nova_agenda()
    ag.carregar_consulta(MEDICOS[1], 1, 7, "Maria Hoje")
    fila = mp.Queue()
    conns = {}
    lenta = _Cliente(conns, fila, "sec_lenta")
    rapida = _Cliente(conns, fila, "sec_rapida")
    a, term = mp.Pipe()
    conns[P.ID_TERMINAL] = a
    tmp = tempfile.mkdtemp()
    srv = Servidor(ag, os.path.join(tmp, "ag.txt"), fila, conns,
                   intervalo_persistencia=0.2)
    srv.iniciar()

    m = MEDICOS[0]
    p1 = lenta.pedir("Lento", m)               # recebe proposta e NÃO responde
    assert p1[0] == P.PROPOSTA and (p1[2], p1[4]) == (2, 0)
    t0 = time.time()
    p2 = rapida.pedir("Rápido", m)             # não pode ficar bloqueada
    assert time.time() - t0 < 1.0, "secretária travada pela outra"
    assert p2[0] == P.PROPOSTA and (p2[2], p2[4]) == (2, 1), p2
    rapida.conn.send((P.CONFIRMA,))
    assert rapida.conn.recv()[0] == P.AGENDADO
    lenta.conn.send((P.RECUSA,))               # recusa: horário volta a ficar livre
    time.sleep(0.2)
    p3 = rapida.pedir("Terceiro", m)
    assert (p3[2], p3[4]) == (2, 0), "recusa não liberou o horário"
    rapida.conn.send((P.CONFIRMA,))
    rapida.conn.recv()
    print("[OK] reserva: secretária lenta não trava as outras; recusa libera o horário")

    assert rapida.pedir("X", "Dr. Ninguém")[0] == P.ERRO
    print("[OK] médico inexistente -> ERRO")

    fila.put((P.CONSULTAR, P.ID_TERMINAL, 1, "Maria Hoje", 1))
    assert term.recv() == (P.RESPOSTA_CONSULTA, 1, MEDICOS[1], 7)
    fila.put((P.CONSULTAR, P.ID_TERMINAL, 2, "Rápido", 1))     # é no dia 2
    assert term.recv() == (P.RESPOSTA_CONSULTA, 2, None, None)
    fila.put((P.CONSULTAR, P.ID_TERMINAL, 3, "Rápido", 2))
    assert term.recv() == (P.RESPOSTA_CONSULTA, 3, m, 1)
    print("[OK] consulta (X, D) do Terminal: acha o médico certo só no dia certo")

    time.sleep(0.5)                            # deixa a persistência rodar
    srv.encerrar()
    ag2, avisos = agenda_mod.carregar(os.path.join(tmp, "ag.txt"), MEDICOS)
    assert not avisos and ag2.snapshot() == ag.snapshot()
    assert ag2.data_inicial == ag.data_inicial
    print("[OK] persistência: arquivo regravado e recarregado é idêntico à memória")


# ---------------------------------------------------------------- 6
def teste_encerramento_com_proposta_aberta():
    ag = nova_agenda()
    fila = Queue()
    conns = {}
    confirmada = _Cliente(conns, fila, "sec_confirma")
    pendente = _Cliente(conns, fila, "sec_pendente")
    confirmando = threading.Event()
    liberar = threading.Event()
    confirmar = ag.confirmar

    def confirmar_pausado(medico, no):
        confirmando.set()
        assert liberar.wait(5), "confirmação bloqueada pelo teste"
        confirmar(medico, no)

    with tempfile.TemporaryDirectory() as tmp, confirmada.conn, pendente.conn:
        arquivo = os.path.join(tmp, "agenda.txt")
        srv = Servidor(ag, arquivo, fila, conns, intervalo_persistencia=60)
        fechamento = threading.Thread(target=srv.encerrar, daemon=True)
        srv.iniciar()
        with patch.object(ag, "confirmar", confirmar_pausado):
            try:
                m = MEDICOS[0]
                assert confirmada.pedir("Confirmada", m)[0] == P.PROPOSTA
                proposta = pendente.pedir("Pendente", m)
                assert proposta[0] == P.PROPOSTA
                confirmada.conn.send((P.CONFIRMA,))
                assert confirmando.wait(3)
                fechamento.start()
                assert pendente.conn.poll(3), "proposta ficou sem resposta no encerramento"
                assert pendente.conn.recv()[0] == P.CANCELADO
                pendente.conn.send((P.CONFIRMA,))   # chegou depois do cancelamento
                fila.put((P.AGENDAR, pendente.nome, "Novo pedido", m))
                assert not os.path.exists(arquivo), "gravou antes de concluir a confirmação"
                assert not srv.encerrado()
            finally:
                liberar.set()
                if fechamento.ident is None:
                    fechamento.start()
                fechamento.join(5)

        assert srv.encerrado() and not fechamento.is_alive()
        assert confirmada.conn.poll(3) and confirmada.conn.recv()[0] == P.AGENDADO
        ag2, avisos = agenda_mod.carregar(arquivo, MEDICOS)
        assert not avisos
        assert ag2.consultar("Confirmada", proposta[2]) == (m, 0)
        assert ag2.consultar("Pendente", proposta[2]) is None
        assert ag2.consultar("Novo pedido", proposta[2]) is None
        assert ag.snapshot(incluir_reservas=True) == ag2.snapshot()
    print("[OK] encerramento: proposta cancelada e confirmação em andamento gravada")


# ---------------------------------------------------------------- 7
def teste_virada_do_dia():
    ag = nova_agenda()
    em_atendimento, sem_ok = MEDICOS[:2]
    ag.carregar_consulta(em_atendimento, 1, 0, "Em atendimento")
    ag.carregar_consulta(sem_ok, 1, 0, "Sem OK")
    ag.carregar_consulta(sem_ok, 2, 0, "Dia seguinte")
    dia = mp.get_context("spawn").Value("i", 1)
    fila = Queue()
    conns = {}
    secretaria = _Cliente(conns, fila, "sec")
    fechou, reabriu, na_fila = (threading.Event() for _ in range(3))

    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        def pipe(duplex=True):
            return tuple(stack.enter_context(c) for c in mp.Pipe(duplex))

        conns[P.ID_TERMINAL], term = pipe()
        conexoes_fe = {"medicos": {}}
        front_ends = {}
        for medico in (em_atendimento, sem_ok, "Plantonista"):
            ok_rx, ok_tx = pipe(False)
            pac_rx, pac_tx = pipe(False)
            front_ends[medico] = (ok_tx, pac_rx)
            if medico == "Plantonista":
                conexoes_fe["plantonista"] = (ok_rx, pac_tx)
            else:
                conexoes_fe["medicos"][medico] = (ok_rx, pac_tx)

        stack.enter_context(secretaria.conn)
        arquivo = os.path.join(tmp, "agenda.txt")
        agenda_mod.salvar(ag, arquivo)
        srv = Servidor(ag, arquivo, fila, conns, dia_compartilhado=dia)
        sis = Sistema(intervalo=0.1, servidor=ClienteServidor(fila, term),
                      conexoes_fe=conexoes_fe, dia_compartilhado=dia)

        def registrar_virada(evento, valor, dia_atual):
            if dia_atual == 1 and evento == "fim_dia":
                fechou.set()
            elif dia_atual == 2 and evento == "reinicio":
                reabriu.set()

        sis.contador.registrar_callback(registrar_virada)
        sis.estado.registrar_ouvinte(
            lambda ev: na_fila.set() if ev.categoria == "chegada" and "Sem OK:" in ev.texto
            else None)
        srv.iniciar()
        sis.iniciar()
        try:
            ok_em_atendimento, pacientes = front_ends[em_atendimento]
            ok_em_atendimento.send((P.PRONTO,))
            sis.chegada.solicitar("Em atendimento", agendada=True)
            sis.chegada.solicitar("Sem OK", agendada=True)
            assert pacientes.poll(3) and pacientes.recv()[:2] == (P.PACIENTE, "Em atendimento")
            assert na_fila.wait(3)
            assert sis.estado.snapshot_filas()["agendados"][sem_ok] == ["Sem OK"]

            assert fechou.wait(3)
            assert not reabriu.wait(0.25), "reabriu antes de receber TERMINEI"
            assert srv.dia_corrente == sis.contador.snapshot()[1] == 1
            assert not any(sis.estado.snapshot_filas()["agendados"].values())
            ok_sem_espera, pacientes = front_ends[sem_ok]
            ok_sem_espera.send((P.PRONTO,))
            ok_em_atendimento.send((P.TERMINEI, "Em atendimento"))
            assert reabriu.wait(3)
            assert srv.dia_corrente == sis.contador.snapshot()[1] == 2

            sis.chegada.solicitar("Dia seguinte", agendada=True)
            assert pacientes.poll(3) and pacientes.recv()[:2] == (P.PACIENTE, "Dia seguinte")
            proposta = secretaria.pedir("Novo agendamento", sem_ok)
            assert proposta[:3] == (P.PROPOSTA, sem_ok, 3)
            secretaria.conn.send((P.CONFIRMA,))
            assert secretaria.conn.poll(3) and secretaria.conn.recv()[0] == P.AGENDADO
        finally:
            sis.parar()
            sis.receptor.join(3)
            srv.encerrar()

        recarregada, avisos = agenda_mod.carregar(arquivo, MEDICOS)
        assert not avisos and recarregada.snapshot() == ag.snapshot()
        assert recarregada.consultar("Sem OK", 1) == (sem_ok, 0)
        assert recarregada.consultar("Novo agendamento", 3) == (sem_ok, 0)
    print("[OK] virada: filas limpas, atendimento concluído, D sincronizado e agenda preservada")


# ---------------------------------------------------------------- 8
def teste_revalida_chegada():
    ag = nova_agenda()
    m = MEDICOS[0]
    ag.carregar_consulta(m, 1, 6, "Intervalo")
    ag.carregar_consulta(m, 1, 7, "Atrasada")
    ag.carregar_consulta(m, 1, 8, "Admitida")
    ag.carregar_consulta(MEDICOS[1], 1, 8, "Corte das 17h")
    ag.carregar_consulta(m, 2, 8, "Dia anterior")
    fila = Queue()
    consultas, liberar, resultados = Queue(), Queue(), Queue()
    consultar = ag.consultar

    def consultar_pausado(nome, dia):
        consultas.put((nome, dia))
        liberar.get(timeout=5)
        return consultar(nome, dia)

    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        lado_srv, lado_term = (stack.enter_context(c) for c in mp.Pipe())
        srv = Servidor(ag, os.path.join(tmp, "agenda.txt"), fila, {P.ID_TERMINAL: lado_srv})
        sis = Sistema(servidor=ClienteServidor(fila, lado_term))

        def acertar_relogio(valor, dia):
            # O teste avança o relógio manualmente enquanto o pipe espera.
            with sis.contador.instante():
                sis.contador._valor = valor
                sis.contador._dia = dia

        def pedir(nome, inicio, fim, *, dia=1, dia_retorno=None):
            acertar_relogio(inicio, dia)
            sis.chegada.solicitar(nome, agendada=True)
            assert consultas.get(timeout=3) == (nome, dia)
            acertar_relogio(fim, dia if dia_retorno is None else dia_retorno)
            liberar.put(None)
            return resultados.get(timeout=3)

        def registrar(ev):
            if ev.categoria in ("chegada", "recusa"):
                resultados.put(ev)

        def perguntar_pausado(nome):
            consultas.put(nome)
            liberar.get(timeout=5)
            return True

        sis.estado.registrar_ouvinte(registrar)
        srv.iniciar()
        sis.chegada.start()
        sis.ctl_agendados.start()
        with patch.object(ag, "consultar", consultar_pausado):
            try:
                ev = pedir("Intervalo", 3, 4)
                assert ev.categoria == "recusa" and "fechada" in ev.texto
                ev = pedir("Atrasada", 7, 8)
                assert ev.categoria == "recusa" and "horário já passou" in ev.texto
                assert pedir("Admitida", 8, 8).categoria == "chegada"
                ev = pedir("Corte das 17h", 8, 9)
                assert ev.categoria == "recusa" and "17:00" in ev.texto
                assert sis.estado.snapshot_filas()["agendados"][MEDICOS[1]] == []
                sis.ctl_agendados.ok_medico(m)
                assert sis.canais_medicos[m].get(timeout=3) == "Admitida"
                assert sis.estado.agendados[m].vazia()

                ev = pedir("Dia anterior", 8, 0, dia=2, dia_retorno=3)
                assert ev.categoria == "recusa" and "dia do pedido" in ev.texto
                assert sis.estado.agendados[m].vazia()

                sis.chegada.perguntar_prioridade = perguntar_pausado
                acertar_relogio(8, 3)
                sis.chegada.solicitar("Prioridade pendente", agendada=False)
                assert consultas.get(timeout=3) == "Prioridade pendente"
                acertar_relogio(9, 3)
                liberar.put(None)
                assert resultados.get(timeout=3).categoria == "recusa"
                snap = sis.estado.snapshot_filas()
                assert snap["prioritarios"] == [] and snap["slots"]["tarde"] == 4
            finally:
                liberar.put(None)
                sis.parar()
                sis.chegada.join(3)
                sis.ctl_agendados.join(3)
                srv.encerrar()
    print("[OK] chegada: revalida dia, turno, atraso e corte; fila segue elegível às 17h")


# ---------------------------------------------------------------- 5
def teste_sistema_completo():
    tmp = tempfile.mkdtemp()
    arq = os.path.join(tmp, "agenda.txt")
    cmd = [sys.executable, "sistema.py", "--sem-gui", "--duracao", "22",
           "--intervalo", "1.5", "--chegadas", "60", "--pedidos", "8",
           "--persistencia", "2", "--agenda", arq]
    for f in os.listdir("logs") if os.path.isdir("logs") else []:
        if f.endswith(".log"):
            os.remove(os.path.join("logs", f))
    saida = subprocess.run(cmd, capture_output=True, text=True, timeout=120).stdout
    assert "Traceback" not in saida, saida[-3000:]
    assert "Sistema encerrado." in saida

    linhas = [l.strip().split(";") for l in open(arq, encoding="utf-8")
              if l.strip() and not l.startswith("#")]
    chaves = [(m, d, h) for m, d, h, _ in linhas]
    assert len(chaves) == len(set(chaves)), "horário duplicado no arquivo!"

    agendados = re.findall(r"\[sec\d\] AGENDADO: (.+?) com (.+?) em (\d\d)/(\d\d)/(\d{4}) "
                           r"às (\d\d):00", saida)
    no_arquivo = {(m, d, int(h), p) for m, d, h, p in linhas}
    for pac, med, dd, mm, aa, hh in agendados:
        assert (med, dd + mm + aa, int(hh) - 8, pac) in no_arquivo, (pac, med)
    assert agendados, "nenhum agendamento feito pelas secretárias"

    chamados = re.findall(r"\[terminal\] \[\d\d:00\] (.+?) chamou (.+?) \(", saida)
    terminados = re.findall(r"\[terminal\] \[\d\d:00\] (.+?) terminou o atendimento de (.+?)\.$",
                            saida, re.M)
    assert len({p for _, p in chamados}) == len(chamados), "paciente chamado 2 vezes"
    # quem terminou foi chamado antes, pelo mesmo profissional
    assert set(terminados) <= set(chamados)
    # no máximo 1 paciente por profissional ficou "em mãos" no encerramento
    assert len(chamados) - len(terminados) <= len(MEDICOS) + 1
    print(f"[OK] sistema completo (11 processos): {len(agendados)} agendamentos das "
          f"secretárias gravados, {len(linhas)} consultas no arquivo, sem duplicatas")
    print(f"[OK] {len(chamados)} pacientes chamados pelo Terminal, {len(terminados)} "
          f"atendimentos concluídos pelos Front Ends (ciclo PRONTO/TERMINEI fecha)")


if __name__ == "__main__":
    teste_concorrencia_multilista()
    teste_reserva_e_consulta()
    teste_encerramento_com_proposta_aberta()
    teste_virada_do_dia()
    teste_revalida_chegada()
    teste_sistema_completo()
    print("Todos os testes da Entrega 2 passaram.")
