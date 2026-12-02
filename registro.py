"""
registro.py - Registro de eventos (log + GUI) dos programas da Entrega 2.

Mesmo padrão do EstadoTerminal.emitir(): várias threads emitem eventos; o
histórico é protegido por mutex; os "ouvintes" (arquivo de log, fila da
GUI, stdout) são chamados FORA do mutex, para que um ouvinte lento não
segure as outras threads.
"""

import os
import threading
import time
from typing import NamedTuple


class Evento(NamedTuple):
    instante: float
    categoria: str
    texto: str


class Registro:
    def __init__(self, caminho_log=None, max_historico=2000):
        self._mutex = threading.Lock()
        self._historico = []
        self._max = max_historico
        self._ouvintes = []
        self._arq = None
        self._arq_mutex = threading.Lock()
        if caminho_log:
            os.makedirs(os.path.dirname(caminho_log) or ".", exist_ok=True)
            self._arq = open(caminho_log, "a", encoding="utf-8")

    def registrar_ouvinte(self, fn):
        self._ouvintes.append(fn)

    def emitir(self, categoria, texto):
        ev = Evento(time.time(), categoria, texto)
        with self._mutex:
            self._historico.append(ev)
            if len(self._historico) > self._max:
                del self._historico[0]
        if self._arq is not None:
            linha = (f"{time.strftime('%H:%M:%S', time.localtime(ev.instante))} "
                     f"{categoria:<11} {texto}\n")
            with self._arq_mutex:
                self._arq.write(linha)
                self._arq.flush()
        for fn in list(self._ouvintes):
            fn(ev)

    def historico(self):
        with self._mutex:
            return list(self._historico)


_stdout_mutex = threading.Lock()


def ouvinte_stdout(prefixo=""):
    """Ouvinte que imprime cada evento numa linha inteira. print() de várias
    threads pode intercalar o texto e o '\\n' de linhas diferentes; aqui a
    linha é escrita de uma vez só, dentro de um mutex."""
    import sys

    def imprimir(ev):
        linha = f"{prefixo}{ev.texto}\n"
        with _stdout_mutex:
            sys.stdout.write(linha)
            sys.stdout.flush()
    return imprimir
