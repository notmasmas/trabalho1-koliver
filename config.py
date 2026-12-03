"""config.py - Parâmetros do Terminal (todos num lugar só)."""

# Segundos REAIS entre dois ticks do Contador de Tempo (1 tick = 1 hora da
# clínica). O enunciado recomenda 5 a 10 s. Pode ser mudado na GUI ou por
# linha de comando (--intervalo).
INTERVALO_TICK = 5.0

# Proporção N:1 do escalonador (N prioritários para 1 comum).
N_PROPORCAO = 3

# Corpo clínico agendado (5 médicos).
MEDICOS = ["Dr. Silva", "Dra. Costa", "Dr. Souza", "Dra. Lima", "Dr. Pereira"]

# Duração simulada de um atendimento, como FRAÇÃO do intervalo do tick.
# O enunciado exige duração MENOR que o tick (ex.: 3 a 5 s para tick de 5 s).
FRACAO_ATENDIMENTO = (0.4, 0.8)

# Atraso simulado da "rede" do mock do servidor (segundos).
LATENCIA_MOCK = (0.05, 0.3)

# ------------------------------------------------------------------ Entrega 2
# Horários em que há consulta (valores do contador): manhã 0-3, tarde 6-9.
HORARIOS_CONSULTA = (0, 1, 2, 3, 6, 7, 8, 9)

# A agenda do servidor cobre os próximos 3 meses.
DIAS_AGENDA = 90

# Arquivo texto da agenda (carregado na inicialização do Servidor).
ARQUIVO_AGENDA = "dados/agenda.txt"

# De quantos em quantos segundos a Thread de Persistência grava a agenda.
INTERVALO_PERSISTENCIA = 5.0

# Dia inicial de operação do sistema (D). O servidor agenda a partir de D + 1.
# O dia 1 corresponde à data "inicio" gravada no arquivo da agenda.
DIA_CORRENTE = 1

# Número de secretárias (mínimo 3, enunciado Tabela 1).
NUM_SECRETARIAS = 3

# Chance de uma secretária em modo automático confirmar a proposta.
PROB_CONFIRMAR_AUTO = 0.8
