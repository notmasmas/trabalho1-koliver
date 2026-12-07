"""
agenda.py - Multilista da agenda dos médicos (Programa Servidor, enunciado 5.1.1).

ESTRUTURA (multilista encadeada, feita à mão):

    Agenda.cabeca
       |
       v
    NoMedico("Dr. Silva") --prox--> NoMedico("Dra. Costa") --prox--> ...
       |  (mutex próprio)              |  (mutex próprio)
       v                               v
    NoConsulta(d1,07,"Ana")         NoConsulta(d1,00,"Rui")
       |                               |
       v                               v
    NoConsulta(d2,00,"Bia")         ...
       |
      ...      sub-lista ordenada por (dia, horário)

  * Lista principal: nomes dos médicos. É montada UMA vez no construtor e
    nunca mais muda (nenhum médico entra ou sai em tempo de execução). Por
    isso pode ser percorrida sem lock.
  * Sub-lista: só os horários OCUPADOS (consultas confirmadas ou reservas
    em andamento), ordenada por (dia, horário). Um horário livre é
    simplesmente um horário que não aparece na sub-lista.

SINCRONIZAÇÃO
  * Cada NoMedico tem o SEU mutex, que protege a sua sub-lista. Assim duas
    threads agendam ao mesmo tempo em médicos diferentes (enunciado:
    "Duas threads do servidor podem agendar simultaneamente se forem em
    agendas de médicos diferentes"), e o mesmo médico é serializado.
  * "Procurar horário livre" + "ocupar" é feito numa ÚNICA seção crítica
    (reservar_primeiro_livre). Se fossem dois passos, duas threads veriam o
    mesmo horário livre e o atribuiriam a dois pacientes (race condition).
  * Nenhuma operação segura o mutex de DOIS médicos ao mesmo tempo
    (consultar() e snapshot() travam um médico por vez, em sequência).
    Sem espera circular => sem deadlock.
  * `_versao_mutex` é um lock "folha": protege só o contador de versão e
    nunca é segurado enquanto se pega outro lock.

RESERVA (decisão de projeto)
  Entre propor um horário à secretária e receber a resposta não há timeout
  (premissa 9). Segurar o mutex do médico durante essa espera travaria
  todas as outras secretárias que quisessem o mesmo médico, possivelmente
  para sempre. Por isso o horário proposto entra na sub-lista como
  RESERVA (confirmada=False) e o mutex é solto. Outra secretária que pedir
  o mesmo médico recebe o próximo horário livre. Se a resposta for
  afirmativa a reserva vira consulta; se for negativa, é removida.
  Reservas não são gravadas no arquivo nem aparecem na consulta do Terminal.
"""

import datetime as dt
import os
import random
import threading

from clinica.infra.config import DIAS_AGENDA, HORARIOS_CONSULTA


# ---------------------------------------------------------------- nós
class NoConsulta:
    __slots__ = ("dia", "horario", "paciente", "confirmada", "prox")

    def __init__(self, dia, horario, paciente, confirmada=True):
        self.dia = dia                  # 1 = primeiro dia da agenda
        self.horario = horario          # valor do Contador de Tempo (0..9)
        self.paciente = paciente
        self.confirmada = confirmada    # False = reserva aguardando secretária
        self.prox = None

    def chave(self):
        return (self.dia, self.horario)


class NoMedico:
    __slots__ = ("nome", "mutex", "cabeca", "prox")

    def __init__(self, nome):
        self.nome = nome
        self.mutex = threading.Lock()   # protege SOMENTE a sub-lista deste médico
        self.cabeca = None              # primeiro NoConsulta
        self.prox = None                # próximo médico na lista principal


# ---------------------------------------------------------------- agenda
class Agenda:
    def __init__(self, medicos, data_inicial, dias=DIAS_AGENDA):
        self.data_inicial = data_inicial        # datetime.date do dia 1
        self.dias = dias                        # agenda cobre os dias 1..dias
        self.cabeca = None
        anterior = None
        for nome in medicos:                    # lista principal (imutável)
            no = NoMedico(nome)
            if anterior is None:
                self.cabeca = no
            else:
                anterior.prox = no
            anterior = no
        self._versao = 0                        # muda a cada alteração confirmada
        self._versao_mutex = threading.Lock()

    # ---------- lista principal (sem lock: nunca muda) ----------
    def medicos(self):
        no = self.cabeca
        while no is not None:
            yield no
            no = no.prox

    def nomes_medicos(self):
        return [m.nome for m in self.medicos()]

    def buscar_medico(self, nome):
        for m in self.medicos():
            if m.nome == nome:
                return m
        return None

    # ---------- datas ----------
    def data_do_dia(self, dia):
        return self.data_inicial + dt.timedelta(days=dia - 1)

    def data_str(self, dia):
        return self.data_do_dia(dia).strftime("%d/%m/%Y")

    def versao(self):
        with self._versao_mutex:
            return self._versao

    def _alterou(self):
        with self._versao_mutex:                # lock folha
            self._versao += 1

    # ---------- operações na sub-lista (CHAMADOR SEGURA med.mutex) ----------
    @staticmethod
    def _inserir_ordenado(med, no):
        """Insere `no` mantendo a ordem (dia, horário). Requer med.mutex."""
        if med.cabeca is None or no.chave() < med.cabeca.chave():
            no.prox = med.cabeca
            med.cabeca = no
            return
        atual = med.cabeca
        while atual.prox is not None and atual.prox.chave() < no.chave():
            atual = atual.prox
        no.prox = atual.prox
        atual.prox = no

    @staticmethod
    def _remover(med, alvo):
        """Remove o nó `alvo` da sub-lista. Requer med.mutex."""
        anterior, atual = None, med.cabeca
        while atual is not None and atual is not alvo:
            anterior, atual = atual, atual.prox
        if atual is None:
            return False
        if anterior is None:
            med.cabeca = atual.prox
        else:
            anterior.prox = atual.prox
        return True

    @staticmethod
    def _ocupado(med, dia, horario):
        """Requer med.mutex."""
        no = med.cabeca
        while no is not None and no.chave() <= (dia, horario):
            if no.chave() == (dia, horario):
                return True
            no = no.prox
        return False

    def _primeiro_livre(self, med, dia_minimo):
        """Primeiro (dia, horário) livre a partir de dia_minimo. Requer
        med.mutex. Percorre os horários candidatos e a sub-lista ordenada
        ao mesmo tempo (uma passada só)."""
        no = med.cabeca
        while no is not None and no.dia < dia_minimo:   # pula o passado
            no = no.prox
        for dia in range(dia_minimo, self.dias + 1):
            for h in HORARIOS_CONSULTA:
                while no is not None and no.chave() < (dia, h):
                    no = no.prox
                if no is None or no.chave() != (dia, h):
                    return dia, h
        return None                                      # agenda lotada

    # ---------- operações públicas (thread-safe) ----------
    def carregar_consulta(self, nome_medico, dia, horario, paciente):
        """Usado na leitura do arquivo. Devolve False se inválida/repetida."""
        med = self.buscar_medico(nome_medico)
        if med is None or not (1 <= dia <= self.dias) \
                or horario not in HORARIOS_CONSULTA:
            return False
        with med.mutex:
            if self._ocupado(med, dia, horario):
                return False
            self._inserir_ordenado(med, NoConsulta(dia, horario, paciente, True))
        return True

    def reservar_primeiro_livre(self, nome_medico, paciente, dia_minimo):
        """Procura E ocupa (como reserva) o primeiro horário livre, numa só
        seção crítica. Devolve o NoConsulta reservado ou None (lotado).
        Levanta KeyError se o médico não existe."""
        med = self.buscar_medico(nome_medico)
        if med is None:
            raise KeyError(nome_medico)
        with med.mutex:
            livre = self._primeiro_livre(med, dia_minimo)
            if livre is None:
                return None
            no = NoConsulta(livre[0], livre[1], paciente, confirmada=False)
            self._inserir_ordenado(med, no)
            return no

    def confirmar(self, nome_medico, no):
        med = self.buscar_medico(nome_medico)
        with med.mutex:
            no.confirmada = True
        self._alterou()                       # fora do mutex do médico

    def cancelar(self, nome_medico, no):
        med = self.buscar_medico(nome_medico)
        with med.mutex:
            self._remover(med, no)

    def consultar(self, paciente, dia):
        """Pedido do Terminal (X, D): qual médico atende X no dia D?
        Trava um médico por vez. Devolve (medico, horario) ou None."""
        achados = []
        for med in self.medicos():
            with med.mutex:
                no = med.cabeca
                while no is not None and no.dia <= dia:
                    if no.dia == dia and no.confirmada and no.paciente == paciente:
                        achados.append((no.horario, med.nome))
                        break
                    no = no.prox
        if not achados:
            return None
        horario, medico = min(achados)        # se houver 2, o mais cedo
        return medico, horario

    def snapshot(self, incluir_reservas=False):
        """Cópia da agenda: [(medico, [(dia, horario, paciente, confirmada)])].
        Um médico por vez; nunca dois mutexes juntos."""
        copia = []
        for med in self.medicos():
            itens = []
            with med.mutex:
                no = med.cabeca
                while no is not None:
                    if no.confirmada or incluir_reservas:
                        itens.append((no.dia, no.horario, no.paciente, no.confirmada))
                    no = no.prox
            copia.append((med.nome, itens))
        return copia


# ---------------------------------------------------------------- arquivo
# Formato (texto, uma consulta por linha):
#   # inicio=DDMMAAAA
#   MEDICO;DATA(DDMMAAAA);CONTADOR(00..09);PACIENTE

def _ler_inicio(linhas):
    for ln in linhas:
        ln = ln.strip()
        if ln.startswith("#") and "inicio=" in ln:
            return dt.datetime.strptime(ln.split("inicio=", 1)[1].strip(),
                                        "%d%m%Y").date()
    return None


def carregar(caminho, medicos):
    """Lê o arquivo e monta a multilista. Devolve (agenda, avisos)."""
    with open(caminho, encoding="utf-8") as f:
        linhas = f.readlines()
    inicio = _ler_inicio(linhas) or dt.date.today()
    agenda = Agenda(medicos, inicio)
    avisos = []
    for n, ln in enumerate(linhas, 1):
        ln = ln.strip()
        if not ln or ln.startswith("#"):
            continue
        try:
            medico, data, cont, paciente = [p.strip() for p in ln.split(";", 3)]
            dia = (dt.datetime.strptime(data, "%d%m%Y").date() - inicio).days + 1
            ok = agenda.carregar_consulta(medico, dia, int(cont), paciente)
        except ValueError:
            ok = False
        if not ok:
            avisos.append(f"linha {n} ignorada: {ln!r}")
    return agenda, avisos


def salvar(agenda, caminho, copia=None):
    """Grava a agenda (só consultas confirmadas). Escreve num arquivo
    temporário e troca de uma vez (os.replace): quem ler o arquivo nunca vê
    uma versão pela metade."""
    copia = copia if copia is not None else agenda.snapshot()
    os.makedirs(os.path.dirname(caminho) or ".", exist_ok=True)
    tmp = caminho + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write("# Agenda da clinica - INE5611 (gerada pelo Servidor)\n")
        f.write(f"# inicio={agenda.data_inicial.strftime('%d%m%Y')}\n")
        f.write("# MEDICO;DATA;CONTADOR;PACIENTE\n")
        for medico, itens in copia:
            for dia, horario, paciente, _ in itens:
                data = agenda.data_do_dia(dia).strftime("%d%m%Y")
                f.write(f"{medico};{data};{horario:02d};{paciente}\n")
    os.replace(tmp, caminho)


_PRIMEIROS = ["Ana", "Bruno", "Carla", "Diego", "Elisa", "Fábio", "Gabi", "Hugo",
              "Iara", "João", "Karen", "Lucas", "Marta", "Nuno", "Olga", "Paulo",
              "Rita", "Sérgio", "Tânia", "Vitor"]
_SOBRENOMES = ["Alves", "Barros", "Cardoso", "Dias", "Esteves", "Freitas",
               "Gomes", "Holanda", "Ignácio", "Jardim", "Klein", "Lopes"]


def gerar_exemplo(caminho, medicos, data_inicial=None, semente=42):
    """Cria um arquivo de agenda de exemplo: o dia 1 bem cheio (para o
    Terminal ter pacientes agendados na demonstração) e alguns horários
    ocupados nos dias seguintes."""
    rng = random.Random(semente)
    agenda = Agenda(medicos, data_inicial or dt.date.today())
    nomes = [f"{p} {s}" for p in _PRIMEIROS for s in _SOBRENOMES]
    rng.shuffle(nomes)
    usados = iter(nomes)
    for med in medicos:
        for h in rng.sample(HORARIOS_CONSULTA, 6):           # dia 1: 6 de 8
            agenda.carregar_consulta(med, 1, h, next(usados))
        for dia in range(2, 8):                               # dias 2..7
            for h in rng.sample(HORARIOS_CONSULTA, rng.randint(1, 4)):
                agenda.carregar_consulta(med, dia, h, next(usados))
    salvar(agenda, caminho)
    return agenda


def garantir_arquivo(caminho, medicos, regenerar=False):
    if regenerar or not os.path.exists(caminho):
        gerar_exemplo(caminho, medicos)


def pacientes_do_dia(caminho, medicos, dia=1):
    """Nomes com consulta no `dia` (usado só para a demonstração do
    Terminal gerar chegadas de agendados realistas)."""
    agenda, _ = carregar(caminho, medicos)
    return [p for _, itens in agenda.snapshot() for d, _, p, _ in itens if d == dia]
