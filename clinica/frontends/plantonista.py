"""
plantonista.py - Programa Front End do Plantonista (enunciado 5.5).

UM único processo. Mesmo ciclo do médico, mas conversando com a Thread de
Controle das Filas de Não Agendados (que escolhe o paciente pela política
N:1 e só despacha dentro do turno). Lógica em base.py.
"""

from clinica.frontends import base as frontend_base

NOME = "Plantonista"


def executar(conn_ok, conn_paciente, gui=True, pos=None):
    frontend_base.executar(NOME, conn_ok, conn_paciente,
                           titulo="Front End - Plantonista", gui=gui,
                           log="logs/fe_plantonista.log", prefixo="plantonista", pos=pos)


if __name__ == "__main__":
    print("Os Front Ends são iniciados junto com o sistema por:  python sistema.py")
