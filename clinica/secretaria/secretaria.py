"""
secretaria.py - Programa Secretária (enunciado 5.2). UM processo por
secretária (no mínimo 3).

Responsabilidades: receber pedidos de agendamento (paciente X, médico Y),
enviar (X, Y) ao Servidor, receber o horário proposto e responder
afirmativa (CONFIRMA) ou negativa (RECUSA, que encerra a sessão).
A secretária NÃO tem acesso ao Contador de Tempo e não decide nada com
base no horário corrente.

THREADS
  * main (GUI)         : janela tkinter. Só faz put() de pedidos e lê
                         snapshots; nunca espera o servidor.
  * Thread Sessão      : consome a fila interna de pedidos (FilaFIFO, com
                         mutex + semáforo próprios) e conduz UMA sessão por
                         vez com o servidor pelo pipe da secretária. Como o
                         pipe é exclusivo desta secretária e só esta thread
                         o usa, as mensagens de duas sessões nunca se misturam.
  * Thread Gerador     : (opcional, modo automático) cria pedidos aleatórios.

DECISÃO (afirmativa/negativa)
  Com GUI, a Thread Sessão posta a proposta e DORME num threading.Event até
  o usuário clicar em Confirmar/Recusar (a GUI nunca bloqueia; quem espera é
  a thread de sessão). No modo automático a decisão é sorteada.
"""

import random
import threading
import time

from clinica.infra import config
from clinica.infra import protocolo as P
from clinica.infra.fila_sync import FilaFIFO
from clinica.infra.registro import Registro, ouvinte_stdout
from clinica.infra.simulados import nome_unico


class _Proposta:
    """A GUI escreve `aceita` antes de sinalizar `decidida`. A Thread Sessão
    também sinaliza ao sair da espera, para retirar a proposta da GUI."""

    def __init__(self, paciente, medico, data, horario):
        self.paciente, self.medico = paciente, medico
        self.data, self.horario = data, horario
        self.aceita = False
        self.decidida = threading.Event()


class Secretaria:
    def __init__(self, indice, fila_requisicoes, conn, medicos,
                 automatica=False, prob_confirmar=config.PROB_CONFIRMAR_AUTO,
                 registro=None):
        self.indice = indice
        self.id = P.id_secretaria(indice)
        self.fila = fila_requisicoes
        self.conn = conn
        self.medicos = list(medicos)
        self.prob_confirmar = prob_confirmar
        self.reg = registro or Registro()

        self.pedidos = FilaFIFO(f"pedidos:{self.id}")    # fila interna
        self.propostas = FilaFIFO(f"propostas:{self.id}")  # sessão -> GUI

        # Estado lido pela GUI (protegido por mutex).
        self._mutex = threading.Lock()
        self._automatica = automatica
        self._em_sessao = None
        self._nao_concluidos = 0           # pedidos enfileirados ou em sessão
        self._contagem = {"agendados": 0, "recusados": 0, "sem_horario": 0}
        self._agendamentos = []

        self._parar = threading.Event()
        self._desconectado = False
        self.t_sessao = threading.Thread(target=self._loop_sessao,
                                         name=f"Sessao-{self.id}", daemon=True)

    # ------------------------------------------------ API (GUI / gerador)
    def solicitar(self, paciente, medico):
        with self._mutex:
            if self._parar.is_set():
                return
            self._nao_concluidos += 1          # conta ANTES de enfileirar
        self.pedidos.put((paciente, medico))

    def set_automatica(self, valor):
        with self._mutex:
            self._automatica = bool(valor)

    def automatica(self):
        with self._mutex:
            return self._automatica

    def snapshot(self):
        with self._mutex:
            return {"em_sessao": self._em_sessao, "contagem": dict(self._contagem),
                    "agendamentos": list(self._agendamentos[-200:]),
                    "pendentes": [f"{p} -> {m}" for p, m in self.pedidos.snapshot()],
                    "desconectado": self._desconectado}

    def iniciar(self):
        self.t_sessao.start()

    def parar(self):
        self._parar.set()

    def ocioso(self):
        with self._mutex:
            return self._nao_concluidos == 0

    # ------------------------------------------------ Thread Sessão
    def _loop_sessao(self):
        while not self._parar.is_set():
            ped = self.pedidos.get(timeout=0.2)     # dorme no semáforo da fila
            if ped is None:
                continue
            with self._mutex:
                self._em_sessao = f"{ped[0]} -> {ped[1]}"
            try:
                self._sessao(*ped)
            except (EOFError, BrokenPipeError, OSError):
                with self._mutex:
                    self._desconectado = True
                self.reg.emitir("erro", "Servidor indisponível: sessão abortada.")
                self._parar.set()
            finally:
                with self._mutex:
                    self._em_sessao = None
                    self._nao_concluidos -= 1

    def _sessao(self, paciente, medico):
        self.reg.emitir("pedido", f"Enviando ({paciente}, {medico}) ao servidor...")
        self.fila.put((P.AGENDAR, self.id, paciente, medico))
        resp = self.conn.recv()                    # espera a proposta

        if resp[0] == P.SEM_HORARIO:
            self._contar("sem_horario")
            self.reg.emitir("recusa", f"{medico} não tem horário livre nos próximos 3 meses.")
            return
        if resp[0] == P.ERRO:
            self.reg.emitir("erro", f"Servidor: {resp[1]}")
            return
        if resp[0] == P.CANCELADO:
            self._cancelada(resp[1])
            return

        _, med, dia, data, horario = resp
        hora = f"{8 + horario:02d}:00"
        self.reg.emitir("info", f"Proposta para {paciente}: {med} em {data} às {hora}.")
        proposta = _Proposta(paciente, med, data, horario)
        try:
            aceita = self._decidir(proposta)
        finally:
            proposta.decidida.set()               # a GUI pode retirar a proposta

        if not self.conn.poll():
            try:
                self.conn.send((P.CONFIRMA if aceita else P.RECUSA,))
            except (EOFError, OSError):
                # O servidor pode ter enviado CANCELADO enquanto a decisão saía.
                if not self.conn.poll():
                    raise
            else:
                if not aceita:
                    self._contar("recusados")
                    self.reg.emitir("recusa", f"Recusado: {paciente} ({med}, {data} {hora}). "
                                              f"Sessão encerrada.")
                    return
        ack = self.conn.recv()
        if ack[0] == P.CANCELADO:
            self._cancelada(ack[1])
        elif ack[0] == P.AGENDADO:
            self._contar("agendados")
            with self._mutex:
                self._agendamentos.append(f"{data} {hora}  {med:<12} {paciente}")
            self.reg.emitir("ok", f"AGENDADO: {paciente} com {med} em {data} às {hora}.")

    def _decidir(self, prop):
        if self.automatica():
            time.sleep(random.uniform(0.05, 0.3))  # "pensando" (sem lock seguro)
            return random.random() < self.prob_confirmar
        self.propostas.put(prop)                   # a GUI mostra
        while not prop.decidida.wait(0.2):         # dorme até o clique
            if self._parar.is_set() or self.conn.poll():
                return False
            if self.automatica():                  # mudou para automático
                return random.random() < self.prob_confirmar
        return prop.aceita

    def _cancelada(self, motivo):
        with self._mutex:
            self._desconectado = True
            self._parar.set()
        self.reg.emitir("recusa", motivo)

    def _contar(self, chave):
        with self._mutex:
            self._contagem[chave] += 1


class GeradorPedidos(threading.Thread):
    """Cria `quantidade` pedidos aleatórios (demonstração / testes)."""

    def __init__(self, secretaria, quantidade, pausa=(0.2, 1.5)):
        super().__init__(name=f"Gerador-{secretaria.id}", daemon=True)
        self.sec, self.qtd, self.pausa = secretaria, quantidade, pausa

    def run(self):
        for _ in range(self.qtd):
            if self.sec._parar.wait(random.uniform(*self.pausa)):
                return
            self.sec.solicitar(nome_unico(), random.choice(self.sec.medicos))


# ====================================================================== GUI
class JanelaSecretaria:
    def __init__(self, root, sec):
        import tkinter as tk
        from tkinter import messagebox, ttk
        from clinica.interface import gui_comum as G
        self.tk, self.G, self.messagebox = tk, G, messagebox
        self.root, self.sec = root, sec
        self.eventos = FilaFIFO("eventos_gui_sec")
        sec.reg.registrar_ouvinte(self.eventos.put)
        self.proposta = None
        self._cache = {}

        root.title(f"Secretária {sec.indice}")
        root.geometry("620x620")
        root.columnconfigure(0, weight=1)
        root.rowconfigure(3, weight=1)

        f = ttk.LabelFrame(root, text="Novo pedido de agendamento", padding=8)
        f.grid(row=0, column=0, sticky="ew", padx=8, pady=(8, 4))
        f.columnconfigure(1, weight=1)
        ttk.Label(f, text="Paciente:").grid(row=0, column=0, sticky="w")
        self.var_pac = tk.StringVar()
        ent = ttk.Entry(f, textvariable=self.var_pac)
        ent.grid(row=0, column=1, sticky="ew", pady=2)
        ent.bind("<Return>", lambda e: self._enviar())
        ttk.Label(f, text="Médico:").grid(row=1, column=0, sticky="w")
        self.var_med = tk.StringVar(value=sec.medicos[0])
        ttk.Combobox(f, textvariable=self.var_med, values=sec.medicos,
                     state="readonly").grid(row=1, column=1, sticky="ew", pady=2)
        b = ttk.Frame(f)
        b.grid(row=2, column=0, columnspan=2, sticky="ew", pady=(4, 0))
        ttk.Button(b, text="Solicitar horário", command=self._enviar).pack(side="left")
        ttk.Button(b, text="Gerar 5 pedidos aleatórios",
                   command=lambda: GeradorPedidos(sec, 5, (0.05, 0.3)).start()
                   ).pack(side="left", padx=6)
        self.var_auto = tk.BooleanVar(value=sec.automatica())
        ttk.Checkbutton(b, text="Responder automaticamente", variable=self.var_auto,
                        command=lambda: sec.set_automatica(self.var_auto.get())
                        ).pack(side="right")

        fp = ttk.LabelFrame(root, text="Proposta do servidor", padding=8)
        fp.grid(row=1, column=0, sticky="ew", padx=8, pady=4)
        self.lbl_prop = ttk.Label(fp, text="(nenhuma)", font=("TkDefaultFont", 11, "bold"))
        self.lbl_prop.pack(anchor="w")
        bp = ttk.Frame(fp)
        bp.pack(anchor="w", pady=(4, 0))
        self.btn_sim = ttk.Button(bp, text="Confirmar", state="disabled",
                                  command=lambda: self._responder(True))
        self.btn_sim.pack(side="left")
        self.btn_nao = ttk.Button(bp, text="Recusar", state="disabled",
                                  command=lambda: self._responder(False))
        self.btn_nao.pack(side="left", padx=6)
        self.lbl_estado = ttk.Label(fp, text="", foreground="#555")
        self.lbl_estado.pack(anchor="w", pady=(4, 0))

        fa = ttk.LabelFrame(root, text="Pendentes / agendados por esta secretária", padding=6)
        fa.grid(row=2, column=0, sticky="ew", padx=8, pady=4)
        fa.columnconfigure((0, 1), weight=1)
        self.lst_pend = tk.Listbox(fa, height=6, exportselection=False)
        self.lst_pend.grid(row=0, column=0, sticky="ew", padx=(0, 3))
        self.lst_ag = tk.Listbox(fa, height=6, exportselection=False)
        self.lst_ag.grid(row=0, column=1, sticky="ew", padx=(3, 0))

        fl, self.txt = G.criar_log(root, 10)
        fl.grid(row=3, column=0, sticky="nsew", padx=8, pady=(4, 8))
        root.protocol("WM_DELETE_WINDOW", self._fechar)
        self._atualizar()

    def _enviar(self):
        pac = self.var_pac.get().strip()
        if not pac:
            self.messagebox.showwarning("Paciente", "Informe o nome do paciente.",
                                        parent=self.root)
            return
        self.sec.solicitar(pac, self.var_med.get())     # só um put()
        self.var_pac.set("")

    def _responder(self, aceita):
        p = self.proposta
        if p is None:
            return
        p.aceita = aceita                  # escreve ANTES de sinalizar
        p.decidida.set()                   # acorda a Thread Sessão
        self.proposta = None
        self.lbl_prop.config(text="(nenhuma)")
        self.btn_sim.config(state="disabled")
        self.btn_nao.config(state="disabled")

    def _fechar(self):
        if self.proposta is not None:
            self._responder(False)
        self.sec.parar()
        self.root.destroy()

    def _set_lista(self, chave, lb, itens):
        if self._cache.get(chave) != itens:
            self._cache[chave] = itens
            lb.delete(0, self.tk.END)
            for i in itens:
                lb.insert(self.tk.END, i)

    def _atualizar(self):
        try:
            if self.proposta is None:
                p = self.sec.propostas.try_get()
                if p is not None and not p.decidida.is_set():
                    self.proposta = p
                    self.lbl_prop.config(text=f"{p.paciente}: {p.medico} em {p.data} "
                                              f"às {8 + p.horario:02d}:00")
                    self.btn_sim.config(state="normal")
                    self.btn_nao.config(state="normal")
            elif self.proposta.decidida.is_set():
                self.proposta = None
                self.lbl_prop.config(text="(nenhuma)")
                self.btn_sim.config(state="disabled")
                self.btn_nao.config(state="disabled")
            s = self.sec.snapshot()
            c = s["contagem"]
            estado = ("SERVIDOR DESCONECTADO" if s["desconectado"] else
                      f"Em sessão: {s['em_sessao']}" if s["em_sessao"] else "Livre")
            self.lbl_estado.config(text=f"{estado}   |   agendados {c['agendados']}, "
                                        f"recusados {c['recusados']}, "
                                        f"sem horário {c['sem_horario']}")
            self._set_lista("pend", self.lst_pend, s["pendentes"])
            self._set_lista("ag", self.lst_ag, s["agendamentos"])
            self.G.drenar_eventos(self.eventos, self.txt)
        finally:
            self.root.after(self.G.ATUALIZACAO_MS, self._atualizar)


# ====================================================================== processo
def executar(indice, fila_requisicoes, conn, medicos=None, gui=True,
             automatica=False, pedidos_auto=0, log=None, pos=None):
    """Ponto de entrada do PROCESSO Secretária (chamado pelo sistema.py)."""
    reg = Registro(log or f"logs/secretaria{indice}.log")
    sec = Secretaria(indice, fila_requisicoes, conn, medicos or config.MEDICOS,
                     automatica=automatica or not gui, registro=reg)
    sec.iniciar()
    gerador = None
    if pedidos_auto:
        gerador = GeradorPedidos(sec, pedidos_auto)
        gerador.start()

    if gui:
        import tkinter as tk
        root = tk.Tk()
        JanelaSecretaria(root, sec)
        from clinica.interface import gui_comum
        gui_comum.posicionar(root, pos)
        root.mainloop()
        sec.parar()
    else:
        reg.registrar_ouvinte(ouvinte_stdout(f"[sec{indice}] "))
        # Sem janela: termina quando acabarem os pedidos (ou o servidor cair).
        if gerador is not None:
            gerador.join()
        while not sec._parar.is_set() and not sec.ocioso():
            sec._parar.wait(0.2)
        sec.parar()
