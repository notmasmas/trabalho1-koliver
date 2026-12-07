"""
servidor.py - Programa Servidor (enunciado 5.1). UM processo.

THREADS
  * Thread Principal  : aceita pedidos (bloqueia em fila_requisicoes.get())
                        e cria uma Thread Atendente por pedido.
                        Obs.: com GUI, a thread "main" do processo fica com o
                        laço do tkinter (exigência do Tk); por isso a Thread
                        Principal do enunciado é uma thread própria.
  * Threads Atendentes: uma por pedido; tratam e encerram.
        a) AGENDAR (X, Y)   -> reserva o 1º horário livre de Y a partir de
                               D+1, propõe à secretária, ESPERA a resposta
                               (sem timeout) e confirma ou desfaz.
        b) CONSULTAR (X, D) -> procura em todas as sub-listas quem atende X
                               no dia D e devolve (Y, horário) ou None.
  * Thread Persistência: de tempos em tempos grava a agenda no arquivo.

O servidor NÃO tem acesso ao Contador de Tempo: não compara horários com o
"agora" (quem faz isso é o Terminal). O único "tempo" que ele conhece é o
dia de operação D, compartilhado com o Terminal, usado para agendar a partir de D+1.

RECURSOS COMPARTILHADOS E PRIMITIVAS
  multilista (sub-lista de cada médico) -> mutex por médico (agenda.py)
  versão da agenda                      -> mutex folha (agenda.py)
  pipe de sessão de cada cliente        -> mutex por cliente (_sessao_mutex)
  arquivo texto                         -> _arquivo_mutex
  contador de threads ativas            -> _ativos_mutex
  eventos do log                        -> mutex do Registro

ORDEM DE TRAVAMENTO (para não haver deadlock):
  sessão do cliente  ->  mutex de UM médico  ->  mutex folha (versão)
  A persistência segura o mutex do arquivo desde a cópia, para ordenar as
  gravações. Copia a agenda médico por médico e grava sem mutex de médico.
  Nenhuma thread segura o mutex de um médico enquanto espera um pipe.
"""

import argparse
import os
import threading
import time

from clinica.infra import config
from clinica.infra import protocolo as P
from clinica.infra.fila_sync import FilaFIFO
from clinica.infra.registro import Registro, ouvinte_stdout
from clinica.servidor import agenda as agenda_mod


class Servidor:
    def __init__(self, agenda, arquivo, fila_requisicoes, conexoes,
                 intervalo_persistencia=config.INTERVALO_PERSISTENCIA,
                 dia_corrente=config.DIA_CORRENTE, registro=None, dia_compartilhado=None):
        """
        conexoes : {id_cliente: Connection} - pipe de cada cliente
                   (secretárias e terminal), usado para as respostas.
        """
        self.agenda = agenda
        self.arquivo = arquivo
        self.fila = fila_requisicoes
        self.conexoes = dict(conexoes)
        self.intervalo_persistencia = intervalo_persistencia
        self._dia_corrente = dia_corrente
        self._dia_compartilhado = dia_compartilhado
        self.reg = registro or Registro()

        # Um mutex por cliente: garante que só UMA thread usa o pipe de um
        # mesmo cliente por vez (uma sessão não mistura mensagens com outra).
        self._sessao_mutex = {c: threading.Lock() for c in self.conexoes}
        self._arquivo_mutex = threading.Lock()
        self._ativos = 0
        self._ativos_mutex = threading.Lock()
        self._atendidos = 0
        self._versao_salva = agenda.versao()
        self._ultima_gravacao = None
        self._parar = threading.Event()
        self._encerrado = threading.Event()
        self._encerrar_mutex = threading.Lock()
        self._atendentes = []  # mantida pela Thread Principal até o seu join

        self.t_principal = threading.Thread(target=self._loop_principal,
                                            name="ThreadPrincipal", daemon=True)
        self.t_persistencia = threading.Thread(target=self._loop_persistencia,
                                               name="ThreadPersistencia", daemon=True)

    # ------------------------------------------------------------ ciclo
    @property
    def dia_corrente(self):
        if self._dia_compartilhado is not None:
            return self._dia_compartilhado.value
        return self._dia_corrente

    def iniciar(self):
        self.t_persistencia.start()
        self.t_principal.start()
        dia = self.dia_corrente
        self.reg.emitir("info", f"Servidor no ar. Agenda de {len(self.conexoes)} "
                                f"clientes; dia de operação D={dia} "
                                f"({self.agenda.data_str(dia)}).")

    def encerrar(self):
        """Bloqueia novos pedidos, aguarda as sessões e grava a agenda final."""
        with self._encerrar_mutex:
            if self._encerrado.is_set():
                return
            if not self._parar.is_set():
                self._parar.set()
                self.fila.put((P.ENCERRAR,))  # acorda a Thread Principal
            self.t_principal.join()
            for t in self._atendentes:
                t.join()
            self.t_persistencia.join()
            self.persistir(forcar=True, final=True)
            for conn in self.conexoes.values():
                conn.close()
            self._encerrado.set()

    def encerrando(self):
        return self._parar.is_set()

    def encerrado(self):
        return self._encerrado.is_set()

    # ------------------------------------------------------------ principal
    def _loop_principal(self):
        while True:
            try:
                msg = self.fila.get()                 # bloqueia: sem busy-wait
            except (EOFError, OSError):
                break
            if self._parar.is_set() or not msg or msg[0] == P.ENCERRAR:
                break
            self._atendentes = [t for t in self._atendentes if t.is_alive()]
            t = threading.Thread(target=self._atender, args=(msg,), daemon=True,
                                 name=f"Atendente-{msg[0]}-{msg[1]}")
            self._atendentes.append(t)
            with self._ativos_mutex:
                self._ativos += 1
            t.start()
        self._parar.set()
        self.reg.emitir("info", "Thread Principal encerrada (não aceita mais pedidos).")

    # ------------------------------------------------------------ atendentes
    def _atender(self, msg):
        try:
            tipo, cliente = msg[0], msg[1]
            conn = self.conexoes.get(cliente)
            if conn is None:
                self.reg.emitir("erro", f"Pedido de cliente desconhecido: {msg!r}")
                return
            # Uma sessão por cliente de cada vez (ver _sessao_mutex).
            with self._sessao_mutex[cliente]:
                if self._parar.is_set():
                    return
                if tipo == P.AGENDAR:
                    self._agendar(conn, cliente, paciente=msg[2], medico=msg[3])
                elif tipo == P.CONSULTAR:
                    self._consultar(conn, cliente, id_pedido=msg[2],
                                    paciente=msg[3], dia=msg[4])
                else:
                    self.reg.emitir("erro", f"Pedido inválido: {msg!r}")
        except (EOFError, BrokenPipeError, OSError) as e:
            self.reg.emitir("erro", f"Cliente {msg[1]} desconectou ({type(e).__name__}).")
        finally:
            with self._ativos_mutex:
                self._ativos -= 1
                self._atendidos += 1

    def _agendar(self, conn, cliente, paciente, medico):
        self.reg.emitir("pedido", f"{cliente}: agendar {paciente} com {medico}.")
        try:
            no = self.agenda.reservar_primeiro_livre(medico, paciente,
                                                     self.dia_corrente + 1)
        except KeyError:
            conn.send((P.ERRO, f"médico desconhecido: {medico}"))
            self.reg.emitir("erro", f"{cliente}: médico desconhecido '{medico}'.")
            return
        if no is None:
            conn.send((P.SEM_HORARIO, medico))
            self.reg.emitir("recusa", f"{cliente}: agenda de {medico} lotada.")
            return

        data = self.agenda.data_str(no.dia)
        resposta = None
        try:
            conn.send((P.PROPOSTA, medico, no.dia, data, no.horario))
            self.reg.emitir("info", f"{cliente}: proposto {medico} em {data} "
                                    f"{8 + no.horario:02d}:00 para {paciente} (reservado).")
            # A proposta não expira. A espera acorda para verificar o encerramento.
            while not self._parar.is_set():
                if conn.poll(0.1) and not self._parar.is_set():
                    resposta = conn.recv()
                    break
            if resposta and resposta[0] == P.CONFIRMA:
                self.agenda.confirmar(medico, no)
                conn.send((P.AGENDADO, medico, no.dia, data, no.horario))
                self.reg.emitir("ok", f"{cliente}: AGENDADO {paciente} com {medico} "
                                      f"em {data} {8 + no.horario:02d}:00.")
                return
        finally:
            if not no.confirmada:
                self.agenda.cancelar(medico, no)

        if resposta is None and self._parar.is_set():
            motivo = "Proposta cancelada por encerramento do servidor."
            self.reg.emitir("recusa", f"{cliente}: {motivo} Paciente: {paciente}.")
            conn.send((P.CANCELADO, motivo))
        else:
            self.reg.emitir("recusa", f"{cliente}: recusou {data} "
                                      f"{8 + no.horario:02d}:00; sessão encerrada.")

    def _consultar(self, conn, cliente, id_pedido, paciente, dia):
        achado = self.agenda.consultar(paciente, dia)
        if achado is None:
            conn.send((P.RESPOSTA_CONSULTA, id_pedido, None, None))
            self.reg.emitir("pedido", f"{cliente}: {paciente} NÃO tem consulta no dia {dia}.")
        else:
            medico, horario = achado
            conn.send((P.RESPOSTA_CONSULTA, id_pedido, medico, horario))
            self.reg.emitir("pedido", f"{cliente}: {paciente} -> {medico} às "
                                      f"{8 + horario:02d}:00 (dia {dia}).")

    # ------------------------------------------------------------ persistência
    def _loop_persistencia(self):
        # wait() com tempo: dorme sem gastar CPU e acorda na hora de parar.
        while not self._parar.wait(self.intervalo_persistencia):
            self.persistir()

    def persistir(self, forcar=False, *, final=False):
        with self._arquivo_mutex:
            if self._parar.is_set() and not final:
                return False
            versao = self.agenda.versao()
            if versao == self._versao_salva and not forcar:
                return False
            copia = self.agenda.snapshot()
            agenda_mod.salvar(self.agenda, self.arquivo, copia)
            self._versao_salva = versao
            self._ultima_gravacao = time.time()
        total = sum(len(i) for _, i in copia)
        self.reg.emitir("persistencia", f"Agenda gravada em {self.arquivo} "
                                        f"({total} consultas, versão {versao}).")
        return True

    # ------------------------------------------------------------ GUI
    def estatisticas(self):
        with self._ativos_mutex:
            ativos, atendidos = self._ativos, self._atendidos
        return {"ativos": ativos, "atendidos": atendidos,
                "versao": self.agenda.versao(), "salva": self._versao_salva,
                "ultima_gravacao": self._ultima_gravacao}


# ====================================================================== GUI
class JanelaServidor:
    def __init__(self, root, servidor):
        import tkinter as tk
        from tkinter import ttk
        from clinica.interface import gui_comum as G
        self.tk, self.G = tk, G
        self.root, self.srv = root, servidor
        self.eventos = FilaFIFO("eventos_gui_servidor")
        servidor.reg.registrar_ouvinte(self.eventos.put)

        root.title("Servidor - Agenda da Clínica")
        root.geometry("900x640")
        root.columnconfigure(0, weight=1)
        root.rowconfigure(2, weight=1)

        topo = ttk.LabelFrame(root, text="Estado", padding=8)
        topo.grid(row=0, column=0, sticky="ew", padx=8, pady=(8, 4))
        self.lbl_estado = ttk.Label(topo, text="", font=("TkDefaultFont", 11, "bold"))
        self.lbl_estado.pack(anchor="w")
        self.lbl_dia = ttk.Label(topo)
        self.lbl_dia.pack(anchor="w")
        self.lbl_persist = ttk.Label(topo, text="")
        self.lbl_persist.pack(anchor="w")
        ttk.Button(topo, text="Gravar agora",
                   command=lambda: threading.Thread(
                       target=servidor.persistir, kwargs={"forcar": True},
                       daemon=True).start()).pack(anchor="e")

        meio = ttk.LabelFrame(root, text="Multilista (médico -> consultas)", padding=6)
        meio.grid(row=1, column=0, sticky="nsew", padx=8, pady=4)
        meio.columnconfigure(1, weight=1)
        self.lst_med = tk.Listbox(meio, height=8, exportselection=False, width=24)
        self.lst_med.grid(row=0, column=0, sticky="ns")
        for nome in servidor.agenda.nomes_medicos():
            self.lst_med.insert(tk.END, nome)
        self.lst_med.selection_set(0)
        self.lst_cons = tk.Listbox(meio, height=8, exportselection=False)
        self.lst_cons.grid(row=0, column=1, sticky="nsew", padx=(6, 0))
        self._cache = None

        fl, self.txt = G.criar_log(root)
        fl.grid(row=2, column=0, sticky="nsew", padx=8, pady=(4, 8))
        root.protocol("WM_DELETE_WINDOW", root.destroy)
        self._atualizar()

    def _atualizar(self):
        if self.srv.encerrando():
            self.root.destroy()
            return
        try:
            e = self.srv.estatisticas()
            dia = self.srv.dia_corrente
            self.lbl_dia.config(text=f"Dia de operação D={dia} ({self.srv.agenda.data_str(dia)})")
            self.lbl_estado.config(text=f"Threads atendentes ativas: {e['ativos']}   |   "
                                        f"pedidos tratados: {e['atendidos']}")
            quando = (time.strftime("%H:%M:%S", time.localtime(e["ultima_gravacao"]))
                      if e["ultima_gravacao"] else "ainda não")
            self.lbl_persist.config(text=f"Versão da agenda: {e['versao']}  |  gravada: "
                                         f"versão {e['salva']} ({quando})")
            sel = self.lst_med.curselection()
            if sel:
                nome = self.lst_med.get(sel[0])
                med = self.srv.agenda.buscar_medico(nome)
                itens = []
                with med.mutex:                      # leitura rápida de UM médico
                    no = med.cabeca
                    while no is not None and len(itens) < 300:
                        itens.append((no.dia, no.horario, no.paciente, no.confirmada))
                        no = no.prox
                linhas = [f"{self.srv.agenda.data_str(d)}  {8 + h:02d}:00  {p}"
                          + ("" if c else "   (reservado)") for d, h, p, c in itens]
                if linhas != self._cache:
                    self._cache = linhas
                    self.lst_cons.delete(0, self.tk.END)
                    for ln in linhas:
                        self.lst_cons.insert(self.tk.END, ln)
            self.G.drenar_eventos(self.eventos, self.txt)
        finally:
            self.root.after(self.G.ATUALIZACAO_MS, self._atualizar)


# ====================================================================== processo
def executar(fila_requisicoes, conexoes, arquivo=config.ARQUIVO_AGENDA,
             intervalo_persistencia=config.INTERVALO_PERSISTENCIA,
             gui=True, log="logs/servidor.log", pos=None, dia_compartilhado=None):
    """Ponto de entrada do PROCESSO Servidor (chamado pelo sistema.py)."""
    reg = Registro(log)
    agenda_mod.garantir_arquivo(arquivo, config.MEDICOS)
    agenda, avisos = agenda_mod.carregar(arquivo, config.MEDICOS)
    srv = Servidor(agenda, arquivo, fila_requisicoes, conexoes,
                   intervalo_persistencia, registro=reg, dia_compartilhado=dia_compartilhado)
    total = sum(len(i) for _, i in agenda.snapshot())
    reg.emitir("info", f"Agenda carregada de {arquivo}: {total} consultas "
                       f"({len(avisos)} linhas ignoradas).")

    if gui:
        import tkinter as tk
        root = tk.Tk()
        JanelaServidor(root, srv)
        from clinica.interface import gui_comum
        gui_comum.posicionar(root, pos)
        srv.iniciar()
        try:
            root.mainloop()
        finally:
            srv.encerrar()
    else:
        reg.registrar_ouvinte(ouvinte_stdout("[servidor] "))
        srv.iniciar()
        try:
            srv.t_principal.join()        # termina quando chegar ENCERRAR
        finally:
            srv.encerrar()


def main():
    ap = argparse.ArgumentParser(description="Servidor da clínica")
    ap.add_argument("--agenda", default=config.ARQUIVO_AGENDA)
    ap.add_argument("--nova-agenda", action="store_true",
                    help="(re)gera um arquivo de agenda de exemplo e sai")
    a = ap.parse_args()
    if a.nova_agenda:
        agenda_mod.garantir_arquivo(a.agenda, config.MEDICOS, regenerar=True)
        print(f"Agenda de exemplo gravada em {os.path.abspath(a.agenda)}")
    else:
        print("O Servidor é iniciado junto com os demais programas por:  python sistema.py")


if __name__ == "__main__":
    main()
