"""
chegada.py - Thread Atendimento de Chegada (produtor das filas).

Fluxo (enunciado 5.3.2.1):
  Consulta AGENDADA:     pergunta ao servidor (X, D) -> (Y, horário) | None
                         horário >= contador atual -> insere na fila do médico Y
                         horário < contador atual  -> recusa por atraso
  Consulta NÃO AGENDADA: há slot no turno? -> pergunta comum/prioritário
                         -> reserva vaga no turno corrente e insere no fim da fila

Regras gerais: nenhuma chegada com contador >= 9 nem em 4, 5 ou 10.

Entrada: quem quiser simular uma chegada (GUI ou teste) chama
`solicitar(...)`, que registra o dia e o horário em uma FilaFIFO própria.
A thread dorme nessa fila (semáforo) enquanto não há pacientes.

O horário do pedido fica no registro do paciente. A admissão usa o dia e
o horário correntes, na mesma seção crítica que insere na fila, depois da
resposta do servidor ou da decisão de prioridade.
"""

import threading
from dataclasses import dataclass
from typing import Optional

from clinica.infra.fila_sync import FilaFIFO
from clinica.terminal.contador import aceita_chegada, horario_str, turno_de
from clinica.terminal.estado import EstadoTerminal, Paciente

NOMES_TURNO = {"manha": "manhã", "tarde": "tarde"}


def _sem_vagas(turno):
    return f"não há mais atendimentos no turno da {NOMES_TURNO[turno]}"


@dataclass
class PedidoChegada:
    nome: str
    agendada: bool
    valor: int
    dia: int
    prioritario: Optional[bool] = None  # só usado em consulta não agendada


class ThreadChegada(threading.Thread):
    def __init__(self, estado: EstadoTerminal, servidor):
        super().__init__(name="Chegada", daemon=True)
        self.estado = estado
        self.servidor = servidor           # qualquer objeto com consultar_agendamento
        self.pedidos = FilaFIFO("pedidos_chegada")
        self._parar = threading.Event()
        self.perguntar_prioridade = None
        estado.contador.registrar_callback(self._ao_tick)

    # ---------- API para a GUI / testes ----------
    def solicitar(self, nome, agendada, prioritario=None):
        est = self.estado
        with est.contador.instante() as (valor, dia, _):
            if self._parar.is_set():
                return
            motivo = self._motivo_recusa(valor, dia)
            if motivo is None:
                self.pedidos.put(PedidoChegada(nome, agendada, valor, dia, prioritario))
                return
        est.emitir("recusa", f"{nome}: {motivo}.", valor=valor)

    def parar(self):
        self._parar.set()

    def _ao_tick(self, evento, valor, dia):
        if evento == "fim_dia":
            while self.pedidos.try_get() is not None:
                pass

    # ---------- thread ----------
    def run(self):
        while not self._parar.is_set():
            # timeout só para reavaliar _parar; sem busy-wait de verdade
            ped = self.pedidos.get(timeout=0.2)
            if ped is not None:
                self._atender(ped)

    def _atender(self, ped: PedidoChegada):
        est = self.estado
        with est.contador.instante() as (valor, _, _):
            motivo = self._motivo_recusa(valor, ped.dia)
            if motivo is None and not ped.agendada:
                turno = turno_de(valor)
                if not est.slots.restantes(turno):
                    motivo = _sem_vagas(turno)
        if motivo is not None:
            est.emitir("recusa", f"{ped.nome}: {motivo}.", valor=valor)
            return
        if ped.agendada:
            self._agendada(ped)
        else:
            self._nao_agendada(ped)

    def _motivo_recusa(self, valor, dia):
        if not self.estado.contador.dia_aberto(dia):
            return "o expediente do dia do pedido já encerrou"
        if valor == 9:
            return "a clínica não aceita novas chegadas a partir das 17:00"
        if not aceita_chegada(valor):
            return "a clínica está fechada neste horário"
        return None

    # ---------- consulta agendada ----------
    def _agendada(self, ped):
        est = self.estado
        resp = self.servidor.consultar_agendamento(ped.nome, ped.dia)
        with est.contador.instante() as (valor, _, _):
            motivo = self._motivo_recusa(valor, ped.dia)
            if motivo is None:
                if resp is None:
                    motivo = "não tem consulta agendada para hoje"
                elif resp.medico not in est.agendados:
                    motivo = f"médico desconhecido '{resp.medico}'"
                elif resp.horario < valor:
                    motivo = (f"consulta era às {horario_str(resp.horario)}; "
                              "horário já passou (não há tolerância de atraso)")
                else:
                    pac = Paciente(ped.nome, medico=resp.medico,
                                   horario=resp.horario, chegada=ped.valor)
                    est.inserir_agendado(pac, ped.dia)
        if motivo is not None:
            est.emitir("recusa", f"{ped.nome}: {motivo}.", valor=valor)
        else:
            est.emitir("chegada",
                       f"{ped.nome}: consulta agendada com {resp.medico} "
                       f"às {horario_str(resp.horario)}. Aguarde ser chamado.",
                       valor=valor)

    # ---------- consulta não agendada ----------
    def _nao_agendada(self, ped):
        est = self.estado
        prioritario = ped.prioritario
        if prioritario is None and self.perguntar_prioridade is not None:
            prioritario = self.perguntar_prioridade(ped.nome)

        pac = Paciente(ped.nome, prioritario=bool(prioritario), chegada=ped.valor)
        with est.contador.instante() as (valor, _, _):
            motivo = self._motivo_recusa(valor, ped.dia)
            if motivo is None:
                turno = turno_de(valor)
                if est.slots.reservar(turno):
                    est.inserir_nao_agendado(pac, ped.dia)
                    restantes = est.slots.restantes(turno)
                else:
                    motivo = _sem_vagas(turno)
        if motivo is not None:
            est.emitir("recusa", f"{ped.nome}: {motivo}.", valor=valor)
            return
        tipo = "prioritário" if prioritario else "comum"
        est.emitir("chegada",
                   f"{ped.nome}: consulta não agendada ({tipo}). "
                   f"Vagas restantes na {NOMES_TURNO[turno]}: {restantes}.",
                   valor=valor)
