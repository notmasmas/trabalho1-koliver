import argparse
import os
import threading
import time

from clinica.infra import config
from clinica.infra.fila_sync import FilaFIFO
from clinica.infra.integracao import CanalPipe, ReceptorFrontEnds
from clinica.infra.mock_servidor import MockServidor
from clinica.infra.registro import ouvinte_stdout
from clinica.infra.simulados import FrontEndSimulado, GeradorChegadas, SorteioNomes
from clinica.terminal.chegada import ThreadChegada
from clinica.terminal.contador import ContadorTempo
from clinica.terminal.controle_agendados import ControleAgendados
from clinica.terminal.controle_naoagendados import ControleNaoAgendados
from clinica.terminal.estado import EstadoTerminal


class Sistema:
    """Monta o Terminal. Dois modos:

    * Entrega 1 (padrão): MockServidor + FrontEndSimulado (threads).
    * Entrega 2 (integrado): `servidor` = ClienteServidor (servidor real) e
      `conexoes_fe` = pipes dos processos Front End. As threads do Terminal
      são exatamente as mesmas; só mudam os objetos "de borda".

    conexoes_fe = {"medicos": {medico: (conn_ok, conn_paciente)},
                   "plantonista": (conn_ok, conn_paciente)}
      conn_ok       : leitura  (FE -> Terminal: PRONTO / TERMINEI)
      conn_paciente : escrita  (Terminal -> FE: PACIENTE / FIM)
    """

    def __init__(self, intervalo=config.INTERVALO_TICK, n=config.N_PROPORCAO,
                 semente=None, latencia=config.LATENCIA_MOCK,
                 servidor=None, conexoes_fe=None, nomes_demo=None, dia_compartilhado=None):
        self.n = n
        self.contador = ContadorTempo(intervalo, dia_compartilhado)

        # HELENA: guarda tudo que as threads compartilham
        self.estado = EstadoTerminal(self.contador, config.MEDICOS)

        # Entrega 1: mock. Entrega 2: ClienteServidor (mesma interface).
        self.servidor = servidor or MockServidor(config.MEDICOS, latencia=latencia,
                                                 semente=semente)
        # Nomes de pacientes agendados para hoje (só para a demonstração).
        self.nomes_demo = SorteioNomes(nomes_demo) if nomes_demo else None

        self.chegada = ThreadChegada(self.estado, self.servidor)

        self.simulados = []
        self.receptor = None
        if conexoes_fe is None:
            self.canais_medicos = {m: FilaFIFO(f"fe:{m}") for m in config.MEDICOS}
            self.canal_plantonista = FilaFIFO("fe:plantonista")
        else:
            tick = lambda: self.contador.intervalo
            self.canais_medicos = {
                m: CanalPipe(conns[1], tick, self.estado)
                for m, conns in conexoes_fe["medicos"].items()}
            self.canal_plantonista = CanalPipe(conexoes_fe["plantonista"][1],
                                               tick, self.estado)

        self.ctl_agendados = ControleAgendados(self.estado, self.canais_medicos)
        self.ctl_naoagendados = ControleNaoAgendados(
            self.estado, self.canal_plantonista, n)

        if conexoes_fe is None:
            self.simulados = [
                FrontEndSimulado(m, (lambda m=m: self.ctl_agendados.ok_medico(m)),
                                 self.canais_medicos[m], self.contador)
                for m in config.MEDICOS
            ]
            self.simulados.append(FrontEndSimulado(
                "Plantonista", self.ctl_naoagendados.ok_plantonista,
                self.canal_plantonista, self.contador))
        else:
            self.receptor = ReceptorFrontEnds(
                self.estado, self.ctl_agendados, self.ctl_naoagendados,
                {m: c[0] for m, c in conexoes_fe["medicos"].items()},
                conexoes_fe["plantonista"][0])

    def iniciar(self):
        for t in (self.ctl_agendados, self.ctl_naoagendados, self.chegada):
            t.start()
        for s in self.simulados:
            s.start()
        if self.receptor is not None:
            self.receptor.start()
        self.contador.start()          # o relógio por último

    def parar(self):
        self.contador.parar()
        self.chegada.parar()
        self.ctl_agendados.parar()
        self.ctl_naoagendados.parar()
        for s in self.simulados:
            s.parar()
        if self.receptor is not None:
            self.receptor.parar()
            for canal in list(self.canais_medicos.values()) + [self.canal_plantonista]:
                canal.fechar()         # avisa os Front Ends (FIM)

    def gerador(self, quantidade, **kw):
        return GeradorChegadas(self.chegada, quantidade,
                               nomes_agendados=self.nomes_demo, **kw)


def ouvinte_arquivo(estado, caminho):
    # HELENA: pros logs
    os.makedirs(os.path.dirname(caminho) or ".", exist_ok=True)
    arq = open(caminho, "a", encoding="utf-8")
    mtx = threading.Lock()                    # várias threads emitem eventos

    def gravar(ev):
        linha = f"{time.strftime('%H:%M:%S', time.localtime(ev.instante))} " \
                f"{ev.categoria:<11} {ev.texto}\n"
        with mtx:
            arq.write(linha)
            arq.flush()
    estado.registrar_ouvinte(gravar)


def main():
    ap = argparse.ArgumentParser(description="Terminal da clínica (Entrega 1)")
    ap.add_argument("--intervalo", type=float, default=config.INTERVALO_TICK,
                    help="segundos reais por hora da clínica")
    ap.add_argument("--n", type=int, default=config.N_PROPORCAO,
                    help="proporção N:1 (prioritários : comuns)")
    ap.add_argument("--semente", type=int, default=None)
    ap.add_argument("--chegadas", type=int, default=0,
                    help="gera N pacientes aleatórios ao iniciar")
    ap.add_argument("--demo", type=float, default=0,
                    help="roda SEM janela por N segundos imprimindo o log")
    ap.add_argument("--fechar-apos", type=float, default=0,
                    help="(GUI) fecha sozinha após N segundos")
    ap.add_argument("--log", default="logs/terminal.log",
                    help="arquivo de log ('' desativa)")
    args = ap.parse_args()

    sis = Sistema(args.intervalo, args.n, args.semente)
    if args.log:
        ouvinte_arquivo(sis.estado, args.log)

    if args.demo > 0:                                   # ---- modo texto
        sis.estado.registrar_ouvinte(ouvinte_stdout())
        sis.iniciar()
        sis.gerador(args.chegadas or 60).start()
        time.sleep(args.demo)
        sis.parar()
        return

    import tkinter as tk                                # ---- modo GUI
    from clinica.terminal.gui import JanelaTerminal
    root = tk.Tk()
    JanelaTerminal(root, sis)                           # registra ouvintes ANTES
    sis.iniciar()
    if args.chegadas:
        sis.gerador(args.chegadas).start()
    if args.fechar_apos > 0:
        root.after(int(args.fechar_apos * 1000), root.destroy)
    root.mainloop()
    sis.parar()


def executar_integrado(fila_requisicoes, conn_servidor, conexoes_fe,
                       intervalo=config.INTERVALO_TICK, n=config.N_PROPORCAO,
                       gui=True, duracao=0, chegadas=0, nomes_demo=None,
                       log="logs/terminal.log", pos=None, dia_compartilhado=None):
    """Ponto de entrada do PROCESSO Terminal na Entrega 2 (sistema.py)."""
    from clinica.infra.integracao import ClienteServidor
    servidor = ClienteServidor(fila_requisicoes, conn_servidor)
    sis = Sistema(intervalo, n, servidor=servidor, conexoes_fe=conexoes_fe,
                  nomes_demo=nomes_demo, dia_compartilhado=dia_compartilhado)
    if log:
        ouvinte_arquivo(sis.estado, log)

    if not gui:
        sis.estado.registrar_ouvinte(ouvinte_stdout("[terminal] "))
        sis.iniciar()
        if chegadas:
            sis.gerador(chegadas).start()
        time.sleep(duracao if duracao > 0 else 60)
        sis.parar()
        time.sleep(0.5)                  # deixa o FIM chegar aos front ends
        return

    import tkinter as tk
    from clinica.terminal.gui import JanelaTerminal
    root = tk.Tk()
    JanelaTerminal(root, sis)
    root.title("Terminal da Clínica - INE5611 (integrado ao Servidor)")
    from clinica.interface import gui_comum
    gui_comum.posicionar(root, pos)
    sis.iniciar()
    if chegadas:
        sis.gerador(chegadas).start()
    if duracao > 0:
        root.after(int(duracao * 1000), root.destroy)
    root.mainloop()
    sis.parar()
    time.sleep(0.3)


if __name__ == "__main__":
    main()
