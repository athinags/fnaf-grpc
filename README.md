
<div>
  <h1> FNAF: Command & Control </h1>
  <img width="128" height="128" alt="TFBear" align="right" src="https://github.com/user-attachments/assets/a5ee2c03-0a48-4311-a093-f8f33e5e0404" />
  <p>---- Projeto de Sistemas Distribuídos ----</p>
  <br><br>
</div>

<h2>Sumário</h2>

- [1. Introdução](#1-introdução)
- [2. Visão Geral do Sistema](#2-visão-geral-do-sistema)
- [3. Arquitetura Final](#3-arquitetura-final)
- [4. Evolução do Projeto por Etapa](#4-evolução-do-projeto-por-etapa)
  - [Etapa 1 — Concepção e Modelagem](#etapa-1--concepção-e-modelagem)
  - [Etapa 2 — Comunicação via Sockets](#etapa-2--comunicação-via-sockets)
  - [Etapa 3 — Mensagens e Service Discovery](#etapa-3--mensagens-e-service-discovery)
  - [Etapa 4 — Sincronização: Relógios Lógicos e Exclusão Mútua](#etapa-4--sincronização-relógios-lógicos-e-exclusão-mútua)
  - [Etapa 5 — Integração com Middleware gRPC](#etapa-5--integração-com-middleware-grpc)
- [5. Consistência, Replicação, Tolerância a Falhas e Segurança](#5-consistência-replicação-tolerância-a-falhas-e-segurança)
- [6. Resultados e Testes](#6-resultados-e-testes)
- [7. Instruções de Execução](#7-instruções-de-execução)
- [8. Desafios e Aprendizados](#8-desafios-e-aprendizados)
- [9. Conclusão](#9-conclusão)
- [10. Melhorias Futuras](#10-melhorias-futuras)

---

## 1. Introdução

O **FNAF: Command & Control** é um projeto desenvolvido ao longo de cinco etapas
na disciplina de Sistemas Distribuídos. Ele simula o gerenciamento distribuído de
animatrônicos mecânicos inspirados no universo do jogo *Five Nights at Freddy's*,
onde cada entidade opera como um processo autônomo em uma rede distribuída.

O sistema foi construído de forma incremental: cada etapa introduziu um novo
conceito de sistemas distribuídos sobre a base anterior, culminando na **Etapa 5**
com a integração do middleware **gRPC**, que substituiu toda a comunicação
TCP + Serialização Java e o UDP Multicast por um protocolo moderno baseado em
HTTP/2 e Protocol Buffers.

### Objetivos

- Modelar um micromundo distribuído com múltiplos processos autônomos
  comunicando-se em rede.
- Documentar a evolução do sistema a cada etapa, aplicando conceitos como
  exclusão mútua, sincronização, relógios lógicos e service discovery.
- Integrar um middleware (gRPC) para substituir a comunicação de baixo nível.

---

## 2. Visão Geral do Sistema

O sistema é composto por três tipos de processos:

- **Central de Controle** — interface de monitoramento e comando;
- **Animatrônicos** — agentes autônomos que se movem por um mapa em grafo,
  reportam status e disputam recursos;
- **Gerenciador de Recursos** — serviço de nomes que registra endereços e
  permite a descoberta dinâmica de processos.

O mapa do ambiente é composto por **11 salas interligadas**: Palco, Refeitório,
Backstage, Covo do Pirata, Almoxarifado, Corredor Oeste, Verificando Escritório
(antecâmara obrigatória), Escritório, Corredor Leste, Cozinha e Banheiros.

Cada animatrônico possui uma interface gráfica própria (Swing) exibindo bateria,
localização, estado de possessão, relógios lógicos e log de eventos em tempo real.

---

## 3. Arquitetura Final

A arquitetura final do sistema (pós Etapa 5) é composta por três processos
principais, cada um expondo um ou mais serviços gRPC. A comunicação ocorre
exclusivamente via HTTP/2 com mensagens serializadas em Protocol Buffers,
definidas no arquivo `fnaf.proto`.

### Componentes

| Componente | Processo | Porta gRPC | Objetivo |
|---|---|---|---|
| Gerenciamento de Recursos | `GerenciadorService` | 3322 | Registro e LOOKUP de endereços |
| Central | `CentralService` | 8000 | Recebe STATUS, devolve COMANDO |
| Animatronic (N) | `AnimatronicService` | 9000+N | Exclusão Mútua P2P (Ricart-Agrawala) |

### Fluxo de Comunicação

A inicialização segue ordem obrigatória: o Gerenciador deve subir primeiro
(demais processos dependem dele para registro/descoberta), em seguida a
Central se registra, e por último cada Animatrônico se registra, descobre
peers e inicia seu ciclo de relatórios.

| Etapa | De | Para | RPC / Ação |
|---|---|---|---|
| Inicialização | Central | Gerenciador | `Registrar(nome='Central', end='...:8000')` |
| Inicialização | Animatronic | Gerenciador | `Registrar(nome, end='...:900N')` |
| Ciclo (10s) | Animatronic | Gerenciador | `Lookup()` → obtém endereço da Central |
| Ciclo (10s) | Animatronic | Central | `EnviarStatus()` → recebe Comando |
| Mutex REQ | Animatronic A | Animatronic B | `SolicitarMutex()` → bloqueia até REP |
| Mutex REP | Animatronic B | Animatronic A | `onNext(MutexResponse)` após liberar SC |
| Descoberta | Animatronic | Gerenciador | `ListarAnimatronicos()` → lista peers |

### Contrato Proto (`fnaf.proto`)

Todos os serviços, mensagens (antes papel da classe `Mensagem.java`) e tipos de
dados são definidos no arquivo `fnaf.proto`. O compilador do Maven gera
automaticamente as classes Java de stub e implementação a partir desse contrato,
eliminando qualquer serialização manual.

```proto
service GerenciadorService {
  rpc Registrar (RegistroRequest) returns (RegistroResponse);
  rpc Lookup (LookupRequest) returns (LookupResponse);
  rpc ListarAnimatronicos (ListarAnimatronicosRequest) returns (ListarAnimatronicosResponse);
}

service CentralService {
  rpc EnviarStatus (StatusRequest) returns (ComandoResponse);
}

service AnimatronicService {
  rpc SolicitarMutex (MutexRequest) returns (MutexResponse);
}
```

---

## 4. Evolução do Projeto por Etapa

### Etapa 1 — Concepção e Modelagem

A primeira etapa estabeleceu o tema, os objetivos e a arquitetura inicial do
sistema, definindo as três entidades principais (Central de Controle,
Animatrônicos e Resource Manager) e as **quatro metas de sistemas
distribuídos** que guiaram o projeto:

1. **Comunicação** — como a Central comanda os animatrônicos e como eles
   reportam status.
2. **Sincronização** — garantir que os animatrônicos não usem o mesmo recurso
   ao mesmo tempo.
3. **Tolerância a falhas** — protocolos para detecção e reporte de erros entre
   animatrônicos.
4. **Consistência** — manter uma visão coerente do estado dos recursos
   compartilhados entre todos os animatrônicos.

A ideia central era criar um ambiente distribuído no mundo ficcional de *Five
Nights at Freddy's*, onde a Central de Controle gerencia todos os
animatrônicos conectados, enquanto o Resource Manager dita e coordena o
acesso a recursos compartilhados.

### Etapa 2 — Comunicação via Sockets

A segunda etapa implementou a comunicação real entre processos:

- **TCP (porta 8000):** a Central opera como servidor, recebendo conexões dos
  animatrônicos a cada ciclo de 10–15 segundos. Garante entrega e ordem das
  mensagens de status e comando.
- **UDP Multicast (porta 3322):** comunicação P2P entre animatrônicos, sem
  garantia de entrega, usada para broadcast de estado (localização e bateria).
- **Interface gráfica Swing:** a Central exibe os animatrônicos conectados em
  uma tabela atualizada em tempo real.
- **Threads por conexão:** cada animatrônico recebe uma thread dedicada na
  Central para não bloquear o servidor.

**Justificativa Processos vs. Threads:** cada componente principal (Central,
Resource Manager, Animatronic) roda em processos separados — garantindo que
falhas em uma unidade não comprometam as demais — mas cada processo usa
múltiplas threads internamente para concorrência. Cada animatrônico emprega
três threads: uma para TCP com a Central, uma para envio UDP P2P e uma para
recepção de multicast. A Central usa threads para a interface gráfica, para o
servidor TCP e uma para cada animatrônico conectado, permitindo
compartilhamento eficiente de estado via memória compartilhada (sem
complexidade de IPC).

O mapa de movimentação dos animatrônicos foi modelado como um **grafo de
adjacência com 10 salas**, definindo quais salas são acessíveis a partir de
cada posição.

### Etapa 3 — Mensagens e Service Discovery

A terceira etapa introduziu a classe `Mensagem.java`, estruturando
formalmente as trocas de dados via TCP, e o **Gerenciador de Recursos** como
serviço de nomes (um "DNS" do sistema). Os animatrônicos deixaram de ter o
endereço da Central *hardcoded*, passando a consultá-lo via `LOOKUP` a cada
ciclo.

```java
public class Mensagem implements Serializable {
    public enum Tipo {
        COMANDO,  // Ex: Central manda o animatronic se mover
        STATUS,   // Ex: Animatronic avisa que a bateria está baixa
        REGISTRO  // Ex: Animatronic deseja conectar-se com a central
    }
    private Tipo tipo;
    private String remetente;
    private String conteudo;
    // construtor e getters
}
```

| Tipo | Direção | Descrição |
|---|---|---|
| STATUS | Animatronic → Central | Bateria, localização e estado |
| COMANDO | Central → Animatronic / Animatronic → Gerenciador | Conserto, movimento, LOOKUP |
| REGISTRO | Central → Gerenciador | Registro do endereço IP e porta para conexão |

A arquitetura passou a ser orientada a eventos e comandos: **EVENTO**
(notificação periódica de status, sem exigir ação imediata), **COMANDO** (ação
como `GOTO` ou `RESTART`) e **REGISTRO** (anúncio de endereço no serviço de
nomes).

Como a Central não inicia contato com os animatrônicos, um `Map` de
`comandosPendentes` armazena comandos até que o animatrônico se conecte
novamente para recebê-los. Também foi introduzido o **estado de "Falha"**, com
a Central ganhando a capacidade de realizar conserto remoto (`RESTART`).

### Etapa 4 — Sincronização: Relógios Lógicos e Exclusão Mútua

A quarta etapa adicionou os mecanismos de sincronização distribuída:
**Relógio de Lamport**, **Relógio Vetorial** e o algoritmo de **Exclusão
Mútua de Ricart-Agrawala** para controlar o acesso ao Escritório.

#### Relógio de Lamport

Cada processo mantém um contador inteiro `L`, seguindo as regras:

1. Evento interno → `L++`
2. Envio → `L++` antes de embalar a mensagem
3. Recebimento → `L = max(L_local, L_remoto) + 1`

Isso garante que se A causou B, então `L(A) < L(B)`.

#### Relógio Vetorial

Cada processo mantém um mapa `V[nome] → inteiro`:

- No envio: `V[self]++`
- No recebimento: `V[i] = max(V[i]_local, V[i]_remoto)` para todo `i`, depois `V[self]++`

Isso permite detectar causalidade exata e eventos simultâneos. A relação de
dominância vetorial é definida como `V(A) <= V(B)` se e somente se
`V(A)[i] <= V(B)[i]` para todo `i`. A Central usa o método
`analisarCausalidade()` para comparar o vetor recém-chegado de cada
animatrônico com os últimos vetores registrados dos demais, identificando
eventos simultâneos quando nenhum vetor domina o outro. Em caso de conflito
com timestamps idênticos, o sistema usa o nome lexicográfico como critério de
desempate.

**Exemplo de detecção de simultaneidade:**

```
Freddy envia STATUS: V = {Freddy:4, Central:3}
Bonnie envia STATUS: V = {Bonnie:4, Central:3}
Central recebe Freddy: V_central = {Central:4, Freddy:4, Bonnie:3}
Central recebe Bonnie: V_central = {Central:5, Freddy:4, Bonnie:4}

-> V_Freddy[Bonnie] = 0 < V_Bonnie[Bonnie] = 4  (Freddy não domina Bonnie)
-> V_Bonnie[Freddy] = 0 < V_Freddy[Freddy] = 4  (Bonnie não domina Freddy)
=> RESULTADO: eventos SIMULTÂNEOS
```

#### Exclusão Mútua Distribuída (Ricart-Agrawala)

O recurso escolhido para exigir exclusão mútua é a sala **Escritório**,
representando um espaço físico com capacidade para um único animatrônico por
vez. Como o método `move()` escolhe destinos aleatoriamente, vários
animatrônicos podem disputar o Escritório simultaneamente. O algoritmo
dispensa um coordenador central — as decisões são tomadas de forma autônoma
com base nos timestamps das requisições.

| Fase | Descrição | Código |
|---|---|---|
| **WANTED** (Solicitação) | O animatrônico incrementa `L`, salva `L_req`, muda estado para WANTED e envia `REQ_MUTEX` (multicast UDP / RPC) para todos. | `solicitarAcessoEscritorio()` |
| **Decisão ao receber REQ** | Decide entre enfileirar ou responder imediatamente: espera-se se está HELD, ou WANTED com prioridade própria (`L_req` menor ou empate lexicográfico). | `processarMensagemP2P()` — `deveEsperar = HELD \|\| (WANTED && euTenhoPrioridade)` |
| **HELD** (Seção Crítica) | Após receber (N-1) REPs, entra no Escritório. Permanece até timeout de 5 segundos. | `entrarNoEscritorio()` — `CountDownLatch(N-1).await()` |
| **RELEASED** (Liberação) | Muda estado para RELEASED e envia `REP_MUTEX` para todos na fila de espera. | `liberarEscritorio()` |

**Garantias do algoritmo:**

- **Segurança** — apenas um processo em HELD simultaneamente, pois só entra
  após receber REP de todos os demais (N-1).
- **Equidade** — menor timestamp de Lamport tem prioridade; empates resolvidos
  lexicograficamente pelo nome do processo (ordem total determinística).
- **Progresso** — todo processo que solicita acesso eventualmente o obtém,
  pois cada processo responde REP a requisições que não bloqueia e processos
  bloqueados respondem ao sair da seção crítica.

> Não foi implementado algoritmo de **Eleição de Líder** nesta etapa, pois a
> arquitetura é simétrica entre os animatrônicos — o Ricart-Agrawala é
> totalmente descentralizado e a Central já atuava apenas como coordenadora
> de monitoramento, não como par no protocolo de exclusão mútua.

### Etapa 5 — Integração com Middleware gRPC

#### O que é gRPC e por que é relevante

O **gRPC** (Google Remote Procedure Call) é um framework de middleware de
comunicação de alto desempenho do Google, combinando **HTTP/2** como
transporte (multiplexação, compressão de cabeçalhos, streams bidirecionais) e
**Protocol Buffers** como formato de serialização binária. Ele resolve
problemas recorrentes de middleware definindo contratos explícitos entre
serviços, eliminando serialização manual e fornecendo geração automática de
código cliente/servidor multi-linguagem.

#### Por que gRPC para este projeto

| Problema (versão TCP/UDP) | Solução (gRPC) |
|---|---|
| Deadlock OOS/OIS: `ObjectOutputStream` devia ser criado antes do `ObjectInputStream`. | HTTP/2 gerencia o handshake internamente, sem ordem de criação manual. |
| Contrato implícito: estrutura da mensagem definida pelo código Java, invisível a outros. | `fnaf.proto` declara explicitamente todos os tipos e serviços — documentação viva. |
| UDP Multicast para Ricart-Agrawala: sem garantia de entrega. | RPC direto: `SolicitarMutex` bloqueia até receber resposta, com timeout configurável. |
| Serialização Java: apenas interoperável com a JVM. | Protocol Buffers: interoperável com qualquer linguagem (Python, Go, C++ etc.). |
| Configuração manual de peers: usuário informava índice e endereços. | `ListarAnimatronicos()`: descoberta automática via Gerenciador — usuário só informa o nome. |

#### Onde e como o middleware foi integrado

O gRPC foi integrado nos três componentes do sistema, substituindo
completamente as primitivas de rede de baixo nível:

- **`GerenciamentodeRecursos.java`** — o servidor TCP manual foi substituído
  por um servidor gRPC Netty, expondo `Registrar`, `Lookup` e
  `ListarAnimatronicos` (este último viabiliza a descoberta automática de
  peers).
- **`Central.java`** — o `ServerSocket` TCP foi substituído por um servidor
  gRPC na porta 8000 implementando `CentralServiceGrpc`. O registro no
  Gerenciador agora usa um stub gRPC bloqueante. A lógica de relógios
  lógicos, análise de causalidade e a interface Swing foram mantidas.
- **`Animatronic.java`** — mudança mais significativa. Além de toda a lógica
  gRPC, ganhou uma interface gráfica própria (Swing, tema escuro) com:
  - Cards de status: Bateria (muda de cor conforme drena), Localização,
    Estado e Mutex.
  - Relógio de Lamport em destaque e Relógio Vetorial ao lado, atualizados
    em tempo real.
  - Card do último comando recebido da Central.
  - Log de eventos colorido por tipo: INFO (verde), COMANDO (amarelo), MUTEX
    (roxo), ERRO (vermelho).
  - Tela completamente preta ao ser possuído — perde controle total da
    interface até receber `RESTART` com sucesso.
  - Bateria esgotada (0%): o processo encerra automaticamente com
    `System.exit(0)`.

#### Mapa de Movimentação — 11 Salas

O mapa foi expandido para **11 salas** com a adição da antecâmara
**Verificando Escritório** (índice 10). O Escritório deixou de ser acessível
diretamente pelo Corredor Oeste — o fluxo obrigatório passou a ser:

```
Corredor Oeste → Verificando Escritório → Escritório → Corredor Leste
```

Isso garante que todo animatrônico que deseja acessar o Escritório passe pela
antecâmara, onde aguarda a concessão do mutex antes de avançar:

```java
// Antecâmara obrigatória — entra em 'Verificando Escritório' ao virar WANTED
synchronized (this) {
    estadoMutex = EstadoMutex.WANTED;
    localizacao = "Verificando Escritório"; // visível na Central durante a espera
    lamportReq = lamport;
    latchREPs = new CountDownLatch(esperados);
}

// Só avança para 'Escritório' após receber todos os REPs
private synchronized void entrarNoEscritorio() {
    estadoMutex = EstadoMutex.HELD;
    localizacao = "Escritório";
}
```

#### Diagrama do Sistema com o Middleware

```
                Registrar(nome, end)
   Central de  ───────────────────────►  Resource
   Controle    ◄───────────────────────   Manager
               RegistroResponse(ok)
       ▲                                     ▲
       │ Reporta status/falha                │ Registrar / Lookup("Central")
       │ Envia comandos                       │ ListarAnimatronicos()
       │                                     │
       │           SolicitarMutex             │ lista de peers+portas
       │           MutexResponse              │
       └───────────►  Animatronics  ◄─────────┘
                    (comunicação P2P
                     totalmente conectada)
```

---

## 5. Consistência, Replicação, Tolerância a Falhas e Segurança

**Consistência:** o sistema mantém consistência eventual — cada animatrônico
reporta seu estado à Central a cada ciclo. Os relógios vetoriais permitem
detectar eventos simultâneos. O Ricart-Agrawala garante consistência forte
para o recurso Escritório (nunca dois processos em HELD simultaneamente).

**Replicação:** não há replicação de dados. O Gerenciador de Recursos é um
ponto único de falha — uma melhoria futura seria replicá-lo usando etcd ou
Consul.

**Tolerância a Falhas:** se um peer cair durante o Ricart-Agrawala, o RPC
expira após 60 segundos e o latch é decrementado, evitando travamentos. Se a
Central estiver indisponível, o animatrônico aguarda 3 segundos e tenta
novamente. Quando a bateria chega a 0%, o processo encerra automaticamente.

**Segurança:** na configuração atual o sistema usa `usePlaintext()` nos
canais gRPC, sem TLS/SSL. Para produção, o gRPC suporta TLS mútuo (mTLS) via
`SslContextBuilder`.

---

## 6. Resultados e Testes

### Cenário: Múltiplos Animatronics

Testes com 2 animatrônicos simultâneos confirmaram que o sistema identifica
corretamente eventos simultâneos e serializa o acesso ao Escritório.

**Log da Central — Detecção de Causalidade:**

```
L=17 V={Central=6, Freddy=12}
[INFO] Freddy -> STATUS recebido | Bateria: 98 | Local: Corredor Oeste
[Lamport: 16 -> 17 aconteceu-antes]
--------------------------------------------------------------
L=19 V={Central=8, Freddy=12, Bonnie=2}
[INFO] Bonnie -> STATUS recebido | Bateria: 100 | Local: Palco
[Lamport: 2 -> 19 aconteceu-antes] [SIMULTANEO com Freddy]
--------------------------------------------------------------
L=25 V={Central=10, Freddy=18, Bonnie=2}
[INFO] Freddy -> STATUS recebido | Local: Escritório
[Lamport: 24 -> 25 aconteceu-antes] [SIMULTANEO com Bonnie]
```

**Log do Animatrônico — Ricart-Agrawala com antecâmara:**

```
[Freddy] L=8 V={Freddy=8}
-> MUTEX: solicitando acesso... (1 peers)
-> Localização: Verificando Escritório ← entra na antecâmara

[Freddy] L=9 V={Freddy=9}
-> MUTEX: REQ enviado L_req=9 aguardando 1 REPs…

[Freddy] L=11 V={Freddy=10, Bonnie=2}
-> MUTEX: REP recebido de Bonnie (faltam 0)

[Freddy] L=12 V={Freddy=12}
-> MUTEX: ENTROU no Escritório (L=12) ← só agora muda para Escritório

[Freddy] L=14 V={Freddy=14}
-> MUTEX: saiu do Escritório — notificando 0 pendente(s)
```

### Cenário: Descoberta Automática de Peers

```
[Bonnie] L=3 V={Bonnie=3}
-> Peers descobertos: {Freddy=9000, Chica=9002}

[Bonnie] L=4 V={Bonnie=4}
-> MUTEX: solicitando acesso... (2 peers)
```

### Conclusões dos testes

- Quando 2 animatrônicos disputam o Escritório, apenas 1 fica em HELD por vez
  (Ricart-Agrawala correto).
- O animatrônico permanece na antecâmara "Verificando Escritório" durante a
  espera.
- Animatrônicos iniciados posteriormente a outros são descobertos
  automaticamente via `ListarAnimatronicos`.
- Eventos simultâneos são detectáveis e expostos pela Central.

---

## 7. Instruções de Execução

### Requisitos

1. Java 17 ou superior (JDK)
2. Maven 3.8+
3. Conexão com internet para baixar dependências gRPC e `protoc`

### Estrutura dos Arquivos

```
fnaf-grpc/
├── pom.xml
├── src/main/proto/
│   └── fnaf.proto
└── src/main/java/fnaf/
    ├── GerenciamentodeRecursos.java
    ├── Central.java
    └── Animatronic.java
```

### Compilação

```bash
cd fnaf-grpc
mvn clean package -DskipTests
```

O Maven irá: (1) baixar o compilador `protoc` automaticamente; (2) compilar o
arquivo `fnaf.proto` e gerar as classes Java do gRPC; (3) compilar o código
Java; (4) empacotar três fat-JARs em `target/`:

- `target/gerenciador.jar`
- `target/central.jar`
- `target/animatronic.jar` — autocontido, pode ser distribuído sem Maven

### Execução — Ordem Obrigatória

| Passo | Comando | Aguardar |
|---|---|---|
| 1 | `java -jar target/gerenciador.jar` | Mensagem `'=== Gerenciador ... porta 3322 ==='` |
| 2 | `java -jar target/central.jar` | Janela Swing da Central abrir |
| 3+ | `java -jar target/animatronic.jar` | Caixa para preencher o nome |

> É necessária a alteração do HOST dependendo do IP da rede.

### Execução em Rede Local (múltiplos computadores)

Para rodar animatrônicos em outros computadores na mesma rede, informe o IP
do computador que hospeda o Gerenciador e a Central ao executar:

```bash
java -jar animatronic.jar
```

O arquivo `animatronic.jar` é autocontido — o outro computador precisa apenas
de Java 17+ instalado, sem Maven. Recomenda-se transferi-lo via Google Drive,
Telegram ou GitHub (evitar zipar, pois o Windows extrai o JAR como pasta).

---

## 8. Desafios e Aprendizados

- **Nomenclatura gerada pelo Protobuf:** campos terminados em `s` geram
  getters inconsistentes entre versões. Solução: renomear para `lista`,
  gerando `getLista(int i)` e `getListaCount()` de forma previsível.
- **Ordem de criação OOS/OIS:** na versão TCP causava deadlock. O gRPC
  elimina completamente esse problema.
- **StreamObserver como mecanismo de bloqueio:** guardar o observer sem
  chamar `onNext`/`onCompleted` foi o insight central para implementar o
  Ricart-Agrawala via gRPC sem polling.
- **Porta dinâmica:** `portaLivre()` simplificou a inicialização (antes o
  usuário precisava informar índice e peers manualmente).
- **Antecâmara "Verificando Escritório":** tornou o estado WANTED visível
  geograficamente no mapa, facilitando o acompanhamento do protocolo de
  mutex pela Central.
- **Interface gráfica do Animatrônico:** uso de `JLayeredPane` com
  `POPUP_LAYER` para a tela de possessão garantiu que o painel preto cobrisse
  toda a janela sem interferir no layout principal, simulando um problema no
  animatrônico.

---

## 9. Conclusão

O projeto FNAF: Command & Control cumpriu todos os objetivos propostos,
construindo um sistema distribuído funcional que implementa os principais
conceitos da disciplina de forma integrada e progressiva. Cada etapa
adicionou uma camada de sofisticação sobre a anterior, tornando a evolução do
sistema diretamente observável na documentação.

A integração do gRPC na Etapa 5 foi a mudança mais transformadora: além de
resolver problemas técnicos concretos, aproximou o projeto de padrões reais
de mercado — empresas como Google, Netflix e Uber utilizam gRPC em produção
pelos mesmos motivos que motivaram a adoção aqui: desempenho,
interoperabilidade e contratos bem definidos.

### Principais Aprendizados

- A definição explícita de contratos (via `.proto`) é mais robusta do que
  contratos implícitos em código, permitindo até testes em outros
  dispositivos como celulares e tablets.
- A implementação do algoritmo de Ricart-Agrawala exige muita atenção ao
  tratamento de falhas e timeouts.
- A antecâmara "Verificando Escritório" tornou o estado WANTED
  geograficamente observável — antes o sistema mostrava o animatrônico no
  Escritório quando ele ainda nem estava lá.
- Os relógios vetoriais são ferramentas poderosas de diagnóstico — a
  detecção de eventos simultâneos ajudou a entender o comportamento
  assíncrono do sistema.
- A descoberta dinâmica de serviços é essencial — hardcodar endereços é a
  principal fonte de fragilidade.
- Um middleware bem projetado como o gRPC abstrai bastante os problemas de
  transporte, permitindo foco na lógica distribuída.

---

## 10. Melhorias Futuras

- **TLS/mTLS:** habilitar criptografia nos canais gRPC com `SslContextBuilder`
  para ambientes de produção.
- **Replicação do Gerenciador:** usar etcd ou Consul para eliminar o ponto
  único de falha no serviço de nomes.
- **Eleição de Líder:** implementar o algoritmo Bully ou Anel para eleger um
  coordenador dinâmico em caso de falha da Central.
- **Persistência de estado:** salvar o estado dos animatrônicos em banco de
  dados para recuperação após reinicialização.
- **Observabilidade:** integrar interceptors gRPC com Prometheus/Grafana para
  monitorar latência e throughput das RPCs.
- **gRPC Streaming:** usar server-streaming para que a Central empurre
  comandos proativamente, sem esperar o próximo ciclo.
- **Servidor gRPC no Android:** permitir que o app móvel receba REQs de mutex
  de outros animatrônicos, participando bidirecionalmente do Ricart-Agrawala.
