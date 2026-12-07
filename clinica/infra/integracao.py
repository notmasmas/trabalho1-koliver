"""
integracao.py - Peças que ligam o Terminal (Entrega 1) aos outros processos
(Entrega 2). O Terminal em si NÃO muda: ele continua chamando
`servidor.consultar_agendamento(X, D)`, `ctl.ok_medico(m)`,
`ctl.ok_plantonista()` e `canal.put(nome)`. Só trocamos quem está por trás.

  ClienteServidor   : substitui o MockServidor. Manda (CONSULTAR, X, D) pela
                      fila de requisições do Servidor e espera a resposta no
                      pipe do Terminal.
  CanalPipe         : substitui a FilaFIFO lida pelo FrontEndSimulado.
                      put(nome) escreve (PACIENTE, nome, tick) no pipe do FE.
  ReceptorFrontEnds : thread que espera mensagens de TODOS os front ends ao
                      mesmo tempo (multiprocessing.connection.wait) e as
                      traduz em ok_medico()/ok_plantonista().
"""

import itertools
import threading
from multiprocessing.connection import wait

from clinica.infra import protocolo as P
from clinica.infra.mock_servidor import Agendamento, ServidorBase


class ClienteServidor(ServidorBase):
    def __init__(self, fila_requisicoes, conn, id_cliente=P.ID_TERMINAL):
        self.fila = fila_requisicoes
        self.conn = conn
        self.id = id_cliente
        self._seq = itertools.count(1)
        # O pipe de resposta é um só. Se duas threads do Terminal
        # consultassem ao mesmo tempo, uma poderia ler a resposta da outra.
        # O mutex torna "enviar pedido + ler resposta" uma operação única.
        self._mutex = threading.Lock()

    def consultar_agendamento(self, paciente, dia):
        with self._mutex:
            pid = next(self._seq)
            self.fila.put((P.CONSULTAR, self.id, pid, paciente, dia))
            try:
                while True:
                    msg = self.conn.recv()
                    if msg[0] == P.RESPOSTA_CONSULTA and msg[1] == pid:
                        break                     # (descarta respostas velhas)
            except (EOFError, OSError):
                return None                       # servidor caiu: "sem agenda"
        _, _, medico, horario = msg
        return None if medico is None else Agendamento(medico, horario)


class CanalPipe:
    """Mesma interface que o Controle usa: put(nome_paciente)."""

    def __init__(self, conn, obter_tick, estado=None):
        self.conn = conn
        self.obter_tick = obter_tick              # lê o intervalo atual do contador
        self.estado = estado
        self._mutex = threading.Lock()            # um send por vez neste pipe

    def put(self, nome):
        try:
            with self._mutex:
                self.conn.send((P.PACIENTE, nome, float(self.obter_tick())))
            return True
        except (BrokenPipeError, OSError):
            if self.estado is not None:
                self.estado.emitir("recusa", f"Front end desconectado; {nome} não foi enviado.")
            return False

    def fechar(self):
        try:
            with self._mutex:
                self.conn.send((P.FIM,))
        except (BrokenPipeError, OSError):
            pass


class ReceptorFrontEnds(threading.Thread):
    def __init__(self, estado, ctl_agendados, ctl_naoagendados, conns_medicos,
                 conn_plantonista):
        """conns_medicos: {medico: Connection (leitura)}"""
        super().__init__(name="ReceptorFrontEnds", daemon=True)
        self.estado = estado
        self.ctl_ag = ctl_agendados
        self.ctl_na = ctl_naoagendados
        # Só esta thread lê estes pipes: o dicionário não precisa de mutex.
        self._origem = {c: m for m, c in conns_medicos.items()}
        self._origem[conn_plantonista] = None     # None = plantonista
        self._parar = threading.Event()

    def parar(self):
        self._parar.set()

    def run(self):
        while not self._parar.is_set() and self._origem:
            # bloqueia até algum FE escrever (timeout só p/ reavaliar _parar)
            for conn in wait(list(self._origem), timeout=0.2):
                quem = self._origem[conn]
                try:
                    msg = conn.recv()
                except (EOFError, OSError):
                    del self._origem[conn]
                    if quem is None:
                        self.ctl_na.desconectar()
                    else:
                        self.ctl_ag.desconectar(quem)
                    self.estado.emitir("info", f"Front end de {quem or 'Plantonista'} "
                                               f"desconectou.")
                    continue
                self._tratar(quem, msg)

    def _tratar(self, medico, msg):
        nome = medico or "Plantonista"
        if msg[0] == P.TERMINEI:
            self.estado.emitir("info", f"{nome} terminou o atendimento de {msg[1]}.")
            self.estado.atendimentos.terminar(nome)
        elif msg[0] == P.PRONTO:
            if medico is None:
                self.ctl_na.ok_plantonista()
            else:
                self.ctl_ag.ok_medico(medico)
