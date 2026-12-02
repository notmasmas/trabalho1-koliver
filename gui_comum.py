"""
gui_comum.py - Peças de interface reaproveitadas pelas janelas da Entrega 2.

Regra de ouro (enunciado 8.8.4): a GUI NUNCA bloqueia as threads de
sincronização e nunca é bloqueada por elas. As threads só fazem put() numa
FilaFIFO de eventos; a GUI, no seu próprio laço (root.after), esvazia essa
fila com try_get() (não bloqueante) e lê snapshots protegidos por mutex.
"""

import time
import tkinter as tk
from tkinter import ttk
from tkinter.scrolledtext import ScrolledText

ATUALIZACAO_MS = 150
MAX_LINHAS_LOG = 600

CORES = {"recusa": "#b00020", "erro": "#b00020", "chegada": "#1b7f3b",
         "ok": "#1b7f3b", "atendimento": "#0b4fb3", "pedido": "#0b4fb3",
         "info": "#666666", "persistencia": "#7a4b00"}


def criar_log(pai, altura=12):
    fl = ttk.LabelFrame(pai, text="Mensagens", padding=4)
    fl.columnconfigure(0, weight=1)
    fl.rowconfigure(0, weight=1)
    txt = ScrolledText(fl, height=altura, state="disabled", wrap="word",
                       font=("TkFixedFont", 9))
    txt.grid(row=0, column=0, sticky="nsew")
    for tag, cor in CORES.items():
        txt.tag_config(tag, foreground=cor)
    return fl, txt


def drenar_eventos(fila, txt, limite=200):
    """Copia até `limite` eventos da fila para a caixa de texto."""
    novos = []
    for _ in range(limite):
        ev = fila.try_get()
        if ev is None:
            break
        novos.append(ev)
    if not novos:
        return novos
    txt.config(state="normal")
    for ev in novos:
        hora = time.strftime("%H:%M:%S", time.localtime(ev.instante))
        txt.insert(tk.END, f"{hora}  {ev.texto}\n", ev.categoria)
    linhas = int(txt.index("end-1c").split(".")[0])
    if linhas > MAX_LINHAS_LOG:
        txt.delete("1.0", f"{linhas - MAX_LINHAS_LOG}.0")
    txt.see(tk.END)
    txt.config(state="disabled")
    return novos


def posicionar(root, pos):
    """Coloca a janela na posição (x, y) da tela, se informada. O lançador
    distribui as janelas em cascata para que nenhuma esconda a outra."""
    if pos is not None:
        root.geometry(f"+{int(pos[0])}+{int(pos[1])}")


def tk_disponivel():
    try:
        import tkinter                      # noqa: F401
        return True
    except ImportError:
        return False
