"""
base.py - Base comum dos Front Ends do Médico e do Plantonista
(enunciado 5.4 e 5.5). Cada front end é um PROCESSO próprio.

PROTOCOLO "terminei, estou livre" (explícito, duas mensagens):

    FE ──(PRONTO)──────────────▶ Terminal     "estou livre, mande paciente"
    FE ◀─(PACIENTE, nome, tick)─ Terminal     nome do próximo paciente
    FE    ... atende (atraso < 1 tick) ...
    FE ──(TERMINEI, nome)──────▶ Terminal     "terminei o atendimento anterior"
    FE ──(PRONTO)──────────────▶ Terminal     pede o próximo  (fecha o ciclo)

  O FE nunca manda PRONTO enquanto tem paciente em mãos, então o Terminal
  nunca recebe dois pedidos do mesmo profissional. Se não há paciente, o
  Terminal guarda o PRONTO (disponibilidade preservada) e o FE simplesmente
  fica bloqueado esperando o nome no pipe, sem gastar CPU.

  A duração do atendimento é uma fração ALEATÓRIA do tick do Contador de
  Tempo (ex.: tick de 5 s -> 2 a 4 s). O Terminal manda o valor do tick
  junto com o nome, pois o intervalo pode ser mudado na janela do Terminal.

THREADS
  * main (GUI)          : janela tkinter que só lê snapshots.
  * Thread Atendimento  : executa o ciclo acima (única que usa os pipes).

RECURSOS COMPARTILHADOS (Thread Atendimento x GUI): o estado do front end
(status, paciente atual, lista de atendidos), protegido por `_mutex`; os
eventos de log vão por uma FilaFIFO.
"""

import random
import threading
import time

from clinica.infra import config
from clinica.infra import protocolo as P
from clinica.infra.registro import Registro, ouvinte_stdout


class FrontEnd:
    def __init__(self, nome, conn_ok, conn_paciente,
                 fracao=config.FRACAO_ATENDIMENTO, registro=None):
        """
        conn_ok       : ponta de ESCRITA do pipe FE -> Terminal.
        conn_paciente : ponta de LEITURA do pipe Terminal -> FE.
        """
        self.nome = nome
        self.conn_ok = conn_ok
        self.conn_paciente = conn_paciente
        self.fracao = fracao
        self.reg = registro or Registro()

        self._mutex = threading.Lock()
        self._status = "iniciando"
        self._paciente = None
        self._inicio = 0.0
        self._duracao = 0.0
        self._atendidos = []
        self._parar = threading.Event()
        self.t_atendimento = threading.Thread(target=self._ciclo, daemon=True,
                                              name=f"Atendimento-{nome}")

    def iniciar(self):
        self.t_atendimento.start()

    def parar(self):
        self._parar.set()

    def ativo(self):
        return self.t_atendimento.is_alive()

    def snapshot(self):
        with self._mutex:
            return {"status": self._status, "paciente": self._paciente,
                    "inicio": self._inicio, "duracao": self._duracao,
                    "atendidos": list(self._atendidos)}

    def _set(self, **campos):
        with self._mutex:
            for k, v in campos.items():
                setattr(self, "_" + k, v)

    # ------------------------------------------------ Thread Atendimento
    def _ciclo(self):
        try:
            self._enviar_pronto()
            while not self._parar.is_set():
                # poll com tempo só para reavaliar _parar; não é busy-wait
                if not self.conn_paciente.poll(0.2):
                    continue
                msg = self.conn_paciente.recv()
                if msg[0] == P.FIM:
                    self.reg.emitir("info", "Terminal encerrou o expediente.")
                    break
                if msg[0] == P.PACIENTE:
                    _, paciente, tick = msg
                    if not self._atender(paciente, tick):
                        break
                    self.conn_ok.send((P.TERMINEI, paciente))   # 1º OK: terminei
                    self._enviar_pronto()                       # 2º OK: estou livre
        except (EOFError, BrokenPipeError, OSError):
            self.reg.emitir("erro", "Conexão com o Terminal perdida.")
        finally:
            self._set(status="encerrado", paciente=None)

    def _enviar_pronto(self):
        self._set(status="aguardando paciente", paciente=None)
        self.conn_ok.send((P.PRONTO,))
        self.reg.emitir("info", "Sinalizou PRONTO ao Terminal.")

    def _atender(self, paciente, tick):
        duracao = random.uniform(*self.fracao) * tick       # sempre < 1 tick
        self._set(status="atendendo", paciente=paciente,
                  inicio=time.time(), duracao=duracao)
        self.reg.emitir("atendimento", f"Atendendo {paciente} "
                                       f"(~{duracao:.1f} s = {duracao / tick:.0%} do tick).")
        if self._parar.wait(duracao):                        # atraso interrompível
            return False
        with self._mutex:
            self._atendidos.append(paciente)
        self.reg.emitir("ok", f"Terminou o atendimento de {paciente}.")
        return True


# ====================================================================== GUI
class JanelaFrontEnd:
    def __init__(self, root, fe, titulo):
        import tkinter as tk
        from tkinter import ttk
        from clinica.interface import gui_comum as G
        from clinica.infra.fila_sync import FilaFIFO
        self.tk, self.G = tk, G
        self.root, self.fe = root, fe
        self.eventos = FilaFIFO("eventos_gui_fe")
        fe.reg.registrar_ouvinte(self.eventos.put)
        self._n = -1

        root.title(titulo)
        root.geometry("460x480")
        root.columnconfigure(0, weight=1)
        root.rowconfigure(2, weight=1)

        f = ttk.LabelFrame(root, text=fe.nome, padding=8)
        f.grid(row=0, column=0, sticky="ew", padx=8, pady=(8, 4))
        self.lbl_status = ttk.Label(f, text="", font=("TkDefaultFont", 12, "bold"))
        self.lbl_status.pack(anchor="w")
        self.barra = ttk.Progressbar(f, maximum=1000)
        self.barra.pack(fill="x", pady=4)
        self.lbl_total = ttk.Label(f, text="")
        self.lbl_total.pack(anchor="w")

        fa = ttk.LabelFrame(root, text="Pacientes atendidos", padding=6)
        fa.grid(row=1, column=0, sticky="ew", padx=8, pady=4)
        fa.columnconfigure(0, weight=1)
        self.lst = tk.Listbox(fa, height=6, exportselection=False)
        self.lst.grid(row=0, column=0, sticky="ew")

        fl, self.txt = G.criar_log(root, 8)
        fl.grid(row=2, column=0, sticky="nsew", padx=8, pady=(4, 8))
        root.protocol("WM_DELETE_WINDOW", self._fechar)
        self._atualizar()

    def _fechar(self):
        self.fe.parar()
        self.root.destroy()

    def _atualizar(self):
        try:
            s = self.fe.snapshot()
            if s["status"] == "atendendo":
                self.lbl_status.config(text=f"Atendendo: {s['paciente']}",
                                       foreground="#0b4fb3")
                frac = (time.time() - s["inicio"]) / max(s["duracao"], 1e-6)
                self.barra["value"] = min(frac, 1.0) * 1000
            else:
                cor = "#1b7f3b" if s["status"] == "aguardando paciente" else "#555"
                self.lbl_status.config(text=s["status"].capitalize(), foreground=cor)
                self.barra["value"] = 0
            if len(s["atendidos"]) != self._n:
                self._n = len(s["atendidos"])
                self.lst.delete(0, self.tk.END)
                for p in reversed(s["atendidos"]):
                    self.lst.insert(self.tk.END, p)
            self.lbl_total.config(text=f"Total atendido: {self._n}")
            self.G.drenar_eventos(self.eventos, self.txt)
        finally:
            self.root.after(100, self._atualizar)


def executar(nome, conn_ok, conn_paciente, titulo, gui=True, log=None, prefixo="fe",
             pos=None):
    """Ponto de entrada comum dos processos de front end."""
    reg = Registro(log)
    fe = FrontEnd(nome, conn_ok, conn_paciente, registro=reg)
    fe.iniciar()
    if gui:
        import tkinter as tk
        root = tk.Tk()
        JanelaFrontEnd(root, fe, titulo)
        from clinica.interface import gui_comum
        gui_comum.posicionar(root, pos)
        root.mainloop()
        fe.parar()
    else:
        reg.registrar_ouvinte(ouvinte_stdout(f"[{prefixo}] "))
        fe.t_atendimento.join()            # termina quando o Terminal encerrar
