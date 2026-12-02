"""
teste_entrega2.py - Testes da Entrega 2 (Servidor, Secretárias, Front Ends
e integração). Rode com:   python teste_entrega2.py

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

import agenda as agenda_mod
import config
import protocolo as P
from servidor import Servidor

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
    teste_sistema_completo()
    print("Todos os testes da Entrega 2 passaram.")
