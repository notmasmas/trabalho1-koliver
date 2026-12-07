"""
medico.py - Programa Front End dos Médicos (enunciado 5.4).

UM processo por médico agendado (5 médicos). Ciclo:
  1. envia PRONTO à Thread de Controle da Fila de Agendados (no Terminal);
  2. espera o nome do paciente;
  3. atende (atraso aleatório menor que um tick do Contador de Tempo);
  4. envia TERMINEI e PRONTO de novo, fechando o ciclo.
Toda a lógica está em base.py (compartilhada com o plantonista).
"""

from clinica.frontends import base as frontend_base


def executar(medico, conn_ok, conn_paciente, gui=True, pos=None):
    slug = medico.replace(".", "").replace(" ", "_").lower()
    frontend_base.executar(medico, conn_ok, conn_paciente,
                           titulo=f"Front End - {medico}", gui=gui,
                           log=f"logs/fe_{slug}.log", prefixo=slug, pos=pos)


if __name__ == "__main__":
    print("Os Front Ends são iniciados junto com o sistema por:  python sistema.py")
