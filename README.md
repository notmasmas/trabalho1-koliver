# Sistema de atendimento da clínica

Projeto de simulação de agendamento e atendimento concorrente. O código está
organizado primeiro por escopo funcional e, dentro dele, por processo e
infraestrutura compartilhada.

## Executar

Na raiz do projeto:

```powershell
python sistema.py
python sistema.py --sem-gui --duracao 40
python main.py --demo 10
```

`sistema.py` mantém o atalho para o lançador do sistema completo;
`main.py` inicia o Terminal isolado, com servidor e front ends simulados.
Os módulos também podem ser executados como pacote, por exemplo
`python -m clinica.sistema`.

## Estrutura

```text
clinica/
  sistema.py             coordena e inicia os processos do sistema completo
  terminal/              processo Terminal e suas regras de atendimento
  servidor/              processo Servidor e agenda persistente
  secretaria/            processo Secretária
  frontends/             processos Front End de médicos e plantonista
  infra/                 configuração, filas, protocolos, logs e integração
  interface/             componentes de GUI compartilhados
tests/                   testes de concorrência e integração
dados/                   arquivo persistente da agenda
logs/                    logs gerados durante a execução
main.py, sistema.py      atalhos de execução na raiz
servidor.py              atalho para opções auxiliares do Servidor
```

### O que é thread e o que é processo

Sim: no modo integrado, cada médico tem seu próprio processo, assim como o
plantonista. `clinica/sistema.py` cria um processo para cada nome da lista
`MEDICOS` em `clinica/infra/config.py` (cinco por padrão), passando o nome do
médico ao mesmo código de `clinica/frontends/medico.py`. Não há um arquivo
separado para cada médico: são cinco instâncias independentes da mesma
implementação. O plantonista usa o processo de `clinica/frontends/plantonista.py`.

Além desses seis processos de Front End, o lançador cria um Servidor, um
Terminal e uma Secretária por instância (três por padrão): são 11 processos no
total com a configuração padrão. Os pipes e a fila entre eles são definidos
em `clinica/infra/protocolo.py`.

As threads ficam dentro de cada processo:

| Escopo | Threads principais |
| --- | --- |
| Terminal | relógio (`terminal/contador.py`), chegada e controles das filas (`terminal/chegada.py`, `terminal/controle_*.py`); no modo integrado, receptor dos Front Ends (`infra/integracao.py`) |
| Servidor | loop de pedidos, persistência e uma thread atendente por pedido (`servidor/servidor.py`) |
| Secretária | thread de sessão e, opcionalmente, gerador de pedidos (`secretaria/secretaria.py`) |
| Cada Front End | thread de atendimento (`frontends/base.py`) |

No modo isolado, o Terminal substitui o Servidor e os Front Ends por mocks e
threads simuladas (`infra/mock_servidor.py` e `infra/simulados.py`). A GUI roda
na thread principal do respectivo processo; ela não é um processo separado.

### Responsabilidade de cada módulo

| Escopo | Arquivo | Papel e execução |
| --- | --- | --- |
| Orquestração | `clinica/sistema.py` | Processo lançador: cria os pipes, a fila e os processos do modo integrado. |
| Terminal | `terminal/main.py` | Monta o Terminal; em modo integrado é o alvo do processo Terminal. |
| Terminal | `terminal/chegada.py` | `ThreadChegada`: recebe e valida chegadas de pacientes. |
| Terminal | `terminal/contador.py` | `ContadorTempo`, uma thread; também define regras de turno e horário. |
| Terminal | `terminal/controle_agendados.py` | `ControleAgendados`, thread que despacha pacientes aos médicos. |
| Terminal | `terminal/controle_naoagendados.py` | `ControleNaoAgendados`, thread que despacha pacientes ao plantonista. |
| Terminal | `terminal/escalonador.py` | Escolhe a ordem das filas; não inicia processo nem thread. |
| Terminal | `terminal/estado.py` | Estado compartilhado e sincronização das filas; não inicia processo nem thread. |
| Terminal | `terminal/gui.py` | Janela do Terminal, executada na thread principal do processo. |
| Servidor | `servidor/servidor.py` | Alvo do processo Servidor; inicia threads para pedidos, persistência e atendimentos. |
| Servidor | `servidor/agenda.py` | Estrutura da agenda e leitura/gravação em arquivo; não inicia processo nem thread. |
| Secretária | `secretaria/secretaria.py` | Alvo de um processo por Secretária; inicia a thread de sessão e gerador opcional. |
| Front Ends | `frontends/medico.py` | Alvo executado em cinco processos separados, um para cada médico configurado. |
| Front Ends | `frontends/plantonista.py` | Alvo do processo independente do plantonista. |
| Front Ends | `frontends/base.py` | Lógica comum; cada processo de Front End inicia sua própria thread de atendimento. |
| Infraestrutura | `infra/config.py` | Parâmetros do sistema; não inicia concorrência. |
| Infraestrutura | `infra/fila_sync.py` | Filas sincronizadas usadas pelas threads; não inicia threads. |
| Infraestrutura | `infra/integracao.py` | Adaptadores de comunicação entre processos; contém a thread receptora do Terminal. |
| Infraestrutura | `infra/mock_servidor.py` | Implementação simulada do Servidor usada no Terminal isolado. |
| Infraestrutura | `infra/protocolo.py` | Tipos de mensagem e identificadores entre processos. |
| Infraestrutura | `infra/registro.py` | Registro de eventos e logs sincronizados. |
| Infraestrutura | `infra/simulados.py` | Threads de Front End e gerador de chegadas para simulação; também sorteio de nomes. |
| Interface | `interface/gui_comum.py` | Funções compartilhadas pelas janelas; não inicia processos nem threads. |
| Testes | `tests/teste_entrega2.py` | Testes de concorrência, Servidor, Secretárias e sistema integrado. |
| Testes | `tests/teste_integracao.py` | Teste de fluxo do Terminal com componentes simulados. |

## Testes

```powershell
python -m tests.teste_entrega2
python -m tests.teste_integracao
```

O segundo teste também tem uma parte gráfica opcional, se Tk estiver
disponível.
