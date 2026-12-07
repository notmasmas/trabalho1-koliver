"""
protocolo.py - Mensagens trocadas ENTRE PROCESSOS (multiprocessing).

Canais (criados pelo lançador sistema.py):

  fila_requisicoes : multiprocessing.Queue (vários produtores -> Servidor).
                     É o "aceitar conexões/pedidos" da Thread Principal.
  sessão secretária: multiprocessing.Pipe duplex (um por secretária).
  resposta terminal: multiprocessing.Pipe duplex (Servidor <-> Terminal).
  FE -> Terminal   : Pipe simplex por front end (PRONTO / TERMINEI).
  Terminal -> FE   : Pipe simplex por front end (PACIENTE / FIM).

Todas as mensagens são tuplas cujo 1º elemento é um dos nomes abaixo.
"""

# ---- Secretária / Terminal -> Servidor (pela fila_requisicoes) ----
AGENDAR = "AGENDAR"          # (AGENDAR, id_cliente, paciente X, medico Y)
CONSULTAR = "CONSULTAR"      # (CONSULTAR, id_cliente, id_pedido, paciente X, dia D)
ENCERRAR = "ENCERRAR"        # (ENCERRAR,)  -> servidor grava e termina

# ---- Servidor -> Secretária (pipe de sessão) ----
PROPOSTA = "PROPOSTA"        # (PROPOSTA, medico, dia, "dd/mm/aaaa", horario)
SEM_HORARIO = "SEM_HORARIO"  # (SEM_HORARIO, medico)   agenda lotada
ERRO = "ERRO"                # (ERRO, texto)
AGENDADO = "AGENDADO"        # (AGENDADO, medico, dia, "dd/mm/aaaa", horario)
CANCELADO = "CANCELADO"      # (CANCELADO, motivo)  proposta cancelada no encerramento

# ---- Secretária -> Servidor (pipe de sessão) ----
CONFIRMA = "CONFIRMA"        # (CONFIRMA,)  resposta afirmativa
RECUSA = "RECUSA"            # (RECUSA,)    resposta negativa: encerra a sessão

# ---- Servidor -> Terminal ----
RESPOSTA_CONSULTA = "RESPOSTA_CONSULTA"   # (.., id_pedido, medico|None, horario|None)

# ---- Front End -> Terminal ----
PRONTO = "PRONTO"            # (PRONTO,)            "estou livre, mande paciente"
TERMINEI = "TERMINEI"        # (TERMINEI, paciente) "terminei o atendimento anterior"

# ---- Terminal -> Front End ----
PACIENTE = "PACIENTE"        # (PACIENTE, nome, segundos_por_tick)
FIM = "FIM"                  # (FIM,)  o Terminal encerrou

ID_TERMINAL = "terminal"


def id_secretaria(i):
    return f"secretaria{i}"
