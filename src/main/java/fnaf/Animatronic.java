package fnaf;

import fnaf.proto.*;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;

import javax.swing.JOptionPane;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * Animatrônico — nó distribuído do micromundo FNaF.
 *
 * MUDANÇAS gRPC vs TCP+ObjectStream
 * ─────────────────────────────────
 * • Comunicação Central  → gRPC blocking stub (CentralServiceGrpc) na porta 8000.
 * • Comunicação Gerenciador → gRPC blocking stub (GerenciadorServiceGrpc) na porta 3322.
 * • Exclusão mútua P2P → cada animatrônico expõe AnimatronicServiceGrpc em sua
 *   própria porta (basePort = 9000 + índice), substituindo o UDP multicast.
 *   Agora SolicitarMutex é uma RPC unária: o chamador bloqueia até receber o OK.
 *   Isso elimina o UDP, simplifica o protocolo e mantém toda semântica do
 *   Ricart-Agrawala.
 *
 * RELÓGIO DE LAMPORT
 *   Evento interno    : L++
 *   Evento de envio   : L++ antes de montar a mensagem
 *   Evento de recv    : L = max(L_local, L_remoto) + 1
 *   Garante: se A causou B (A→B), então L(A) < L(B).
 *
 * RELÓGIO VETORIAL
 *   Envio      : V[self]++, embarca V na mensagem
 *   Recebimento: V[i] = max(V[i]_local, V[i]_remoto) ∀i; depois V[self]++
 *   Permite detectar causalidade exata e eventos simultâneos (concorrentes).
 *
 * EXCLUSÃO MÚTUA — RICART-AGRAWALA
 *   Recurso compartilhado: sala "Escritório".
 *   1. Deseja entrar: estado=WANTED, L++, salva L_req, envia REQ para todos via gRPC.
 *   2. Ao receber REQ alheio (RPC SolicitarMutex):
 *      - Se HELD, ou (WANTED e eu tenho prioridade): enfileira e bloqueia o RPC.
 *      - Caso contrário: responde REP imediatamente.
 *   3. Quando todos os N-1 RPCs retornam: entra na seção crítica (HELD).
 *   4. Ao sair: RELEASED, libera todos os RPCs bloqueados na fila.
 */
public class Animatronic {

    private static final int GER_PORT   = 3322;
    private static final int CENTRAL_PORT = 8000;
    // Porta gRPC deste animatrônico = BASE_PORT + índice informado pelo usuário
    private static final int BASE_PORT  = 9000;
    private static final int CICLO_MS   = 10_000;

    private static final Logger logger = Logger.getLogger(Animatronic.class.getName());

    // ---- Identidade ---------------------------------------------------------
    public  final String nome;
    private final int    totalNos;
    /** Porta gRPC própria deste animatrônico (para receber SolicitarMutex de outros) */
    private final int    portaGrpc;

    // ---- Estado -------------------------------------------------------------
    private volatile int     bateria;
    private volatile String  localizacao;
    private volatile boolean possuido = false;

    // ---- Relógios lógicos (protegidos por 'this') ---------------------------
    private int lamport = 0;
    private final Map<String, Integer> vetorial = new LinkedHashMap<>();

    // ---- Ricart-Agrawala ----------------------------------------------------
    private enum EstadoMutex { RELEASED, WANTED, HELD }
    private volatile EstadoMutex estadoMutex = EstadoMutex.RELEASED;
    private int lamportReq = 0;
    /**
     * Fila de StreamObservers bloqueados aguardando REP.
     * Ao liberarmos o Escritório, completamos cada observer pendente.
     */
    private final List<StreamObserver<MutexResponse>> filaEspera = new ArrayList<>();
    /** Contagem regressiva de REPs aguardados antes de entrar na SC */
    private volatile CountDownLatch latchREPs = null;

    // ---- Endereços dos peers (nome → "host:porta") ---------------------------
    /** Mapa nome → porta gRPC dos outros animatrônicos (preenchido no início) */
    private final Map<String, Integer> portasPeers = new LinkedHashMap<>();

    // =========================================================================
    //  CONSTRUTOR
    // =========================================================================
    public Animatronic(String nome, int totalNos, int indice,
                       Map<String, Integer> portasPeers) {
        this.nome       = nome;
        this.totalNos   = totalNos;
        this.portaGrpc  = BASE_PORT + indice;
        this.bateria    = 100;
        this.localizacao = "Foxy".equals(nome) ? "Covo do Pirata" : "Palco";
        vetorial.put(nome, 0);
        this.portasPeers.putAll(portasPeers);
    }

    public void ligar() throws IOException {
        iniciarServidorGrpc();
        new Thread(this::cicloRelatorio, nome + "-central").start();
        log("Animatrônico ligado. Local inicial: " + localizacao
            + " | portaGrpc=" + portaGrpc);
    }

    // =========================================================================
    //  SERVIDOR gRPC PRÓPRIO (para receber SolicitarMutex de peers)
    // =========================================================================
    private void iniciarServidorGrpc() throws IOException {
        Server server = ServerBuilder
                .forPort(portaGrpc)
                .addService(new AnimatronicServiceImpl())
                .build()
                .start();
        log("Servidor gRPC próprio na porta " + portaGrpc);
        // Encerra junto com o processo
        Runtime.getRuntime().addShutdownHook(new Thread(server::shutdown));
    }

    // =========================================================================
    //  AnimatronicServiceImpl — recebe REQ_MUTEX de peers
    // =========================================================================
    /**
     * Implementação do serviço gRPC AnimatronicService.
     *
     * Substituição do bloco UDP "REQ_MUTEX" em processarMensagemP2P().
     * A RPC bloqueia (mantém o StreamObserver sem chamar onNext/onCompleted)
     * enquanto este nó estiver em HELD ou tiver prioridade no WANTED.
     * Quando a seção crítica é liberada, liberarEscritorio() chama onNext+onCompleted
     * para todos os observers na filaEspera.
     */
    class AnimatronicServiceImpl extends AnimatronicServiceGrpc.AnimatronicServiceImplBase {
        @Override
        public void solicitarMutex(MutexRequest req,
                                   StreamObserver<MutexResponse> obs) {
            String remetente = req.getRemetente();
            int    lRemoto   = req.getLamportReq();

            // Atualiza relógios
            synchronized (Animatronic.this) {
                lamport = Math.max(lamport, lRemoto) + 1;
                vetorial.merge(remetente, lRemoto, Math::max);
                vetorial.merge(nome, 1, Integer::sum);
            }

            boolean deveEsperar;
            synchronized (Animatronic.this) {
                boolean tenhoHeld   = estadoMutex == EstadoMutex.HELD;
                boolean tenhoWanted = estadoMutex == EstadoMutex.WANTED;
                boolean euTenhoPrioridade =
                        (lamportReq < lRemoto) ||
                        (lamportReq == lRemoto && nome.compareTo(remetente) < 0);
                deveEsperar = tenhoHeld || (tenhoWanted && euTenhoPrioridade);

                if (deveEsperar) {
                    filaEspera.add(obs);   // guardamos o observer; liberado depois
                    log("MUTEX: REQ de " + remetente
                        + " enfileirado (L_req_meu=" + lamportReq
                        + " L_req_dele=" + lRemoto + ")");
                }
            }

            if (!deveEsperar) {
                // Responde imediatamente
                log("MUTEX: respondendo REP imediato para " + remetente);
                enviarRepMutex(obs);
            }
            // Se deveEsperar, o obs permanece guardado na filaEspera;
            // liberarEscritorio() vai completar mais tarde.
        }

        private void enviarRepMutex(StreamObserver<MutexResponse> obs) {
            int l;
            Map<String, Integer> v;
            synchronized (Animatronic.this) { l = lamport; v = new LinkedHashMap<>(vetorial); }
            obs.onNext(MutexResponse.newBuilder()
                    .setRemetente(nome)
                    .setRelogioLamport(l)
                    .setRelogioVetorial(toProtoVetorial(v))
                    .build());
            obs.onCompleted();
        }
    }

    // =========================================================================
    //  CICLO DE RELATÓRIO PARA A CENTRAL (gRPC blocking)
    // =========================================================================
    private void cicloRelatorio() {
        while (true) {
            try {
                String endCentral = consultarGerenciador();
                if (!endCentral.isEmpty()) {
                    String[] partes = endCentral.split(":");
                    ManagedChannel canal = ManagedChannelBuilder
                            .forAddress(partes[0], Integer.parseInt(partes[1]))
                            .usePlaintext()
                            .build();
                    try {
                        CentralServiceGrpc.CentralServiceBlockingStub stub =
                                CentralServiceGrpc.newBlockingStub(canal);

                        // Evento de ENVIO
                        int l; Map<String, Integer> v; String info;
                        synchronized (this) {
                            eventoEnvio();
                            l = lamport; v = new LinkedHashMap<>(vetorial);
                            info = possuido
                                ? "POSSUIDO"
                                : "Bateria: " + bateria + " | Local: " + localizacao
                                  + " | Mutex: " + estadoMutex;
                        }

                        StatusRequest req = StatusRequest.newBuilder()
                                .setNome(nome)
                                .setInfo(info)
                                .setRelogioLamport(l)
                                .setRelogioVetorial(toProtoVetorial(v))
                                .build();

                        log("STATUS enviado -> Central  (L=" + l + ")");
                        ComandoResponse resp = stub.enviarStatus(req);

                        // Evento de RECEBIMENTO
                        synchronized (this) {
                            eventoRecebimento(resp.getRelogioLamport(),
                                              resp.getRelogioVetorial().getEntradasMap());
                        }
                        log("RESPOSTA da Central: " + resp.getComando()
                            + "  (L=" + lamport + " V=" + vetorial + ")");
                        processarComando(resp.getComando());
                    } finally {
                        canal.shutdown();
                    }
                }

                if (estadoMutex == EstadoMutex.RELEASED) atualizarEstado();
                Thread.sleep(CICLO_MS);

            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log("Erro na conexão com a Central: " + e.getMessage());
                try { Thread.sleep(3000); } catch (InterruptedException ignored) {}
            }
        }
    }

    // =========================================================================
    //  CONSULTA AO GERENCIADOR (gRPC)
    // =========================================================================
    private String consultarGerenciador() {
        ManagedChannel canal = ManagedChannelBuilder
                .forAddress("127.0.0.1", GER_PORT)
                .usePlaintext()
                .build();
        try {
            GerenciadorServiceGrpc.GerenciadorServiceBlockingStub stub =
                    GerenciadorServiceGrpc.newBlockingStub(canal);
            int l; Map<String, Integer> v;
            synchronized (this) { eventoEnvio(); l = lamport; v = new LinkedHashMap<>(vetorial); }

            LookupRequest req = LookupRequest.newBuilder()
                    .setRemetente(nome)
                    .setRelogioLamport(l)
                    .setRelogioVetorial(toProtoVetorial(v))
                    .build();
            return stub.lookup(req).getEndereco();
        } catch (Exception e) {
            return "";
        } finally {
            canal.shutdown();
        }
    }

    // =========================================================================
    //  REGISTRO NO GERENCIADOR (gRPC)
    // =========================================================================
    private void registrarNoGerenciador() {
        ManagedChannel canal = ManagedChannelBuilder
                .forAddress("127.0.0.1", GER_PORT)
                .usePlaintext()
                .build();
        try {
            GerenciadorServiceGrpc.GerenciadorServiceBlockingStub stub =
                    GerenciadorServiceGrpc.newBlockingStub(canal);
            int l; Map<String, Integer> v;
            synchronized (this) { eventoEnvio(); l = lamport; v = new LinkedHashMap<>(vetorial); }

            RegistroRequest req = RegistroRequest.newBuilder()
                    .setNome(nome)
                    .setEndereco("127.0.0.1:" + portaGrpc)
                    .setRelogioLamport(l)
                    .setRelogioVetorial(toProtoVetorial(v))
                    .build();
            stub.registrar(req);
            log("Registrado no Gerenciador como 127.0.0.1:" + portaGrpc);
        } catch (Exception e) {
            log("Erro ao registrar no Gerenciador: " + e.getMessage());
        } finally {
            canal.shutdown();
        }
    }

    // =========================================================================
    //  ATUALIZAÇÃO DE ESTADO
    // =========================================================================
    private void atualizarEstado() {
        synchronized (this) {
            bateria = Math.max(0, bateria - 1);
            eventoInterno();
        }

        String proximo = move(localizacao);

        if ("Escritório".equals(proximo) && !"Escritório".equals(localizacao)) {
            new Thread(() -> {
                solicitarAcessoEscritorio();
                try { Thread.sleep(5000); } catch (InterruptedException ignored) {}
                liberarEscritorio();
            }, nome + "-mutex").start();
        } else {
            synchronized (this) {
                localizacao = proximo;
                eventoInterno();
            }
            log("Moveu para: " + proximo + "  (L=" + lamport + ")");
        }

        if (!possuido && new Random().nextFloat() < 0.05f) {
            possuido = true;
            synchronized (this) { eventoInterno(); }
            log("ATENÇÃO: " + nome + " foi possuído!  (L=" + lamport + ")");
        }
    }

    // =========================================================================
    //  EXCLUSÃO MÚTUA — RICART-AGRAWALA via gRPC
    // =========================================================================
    private void solicitarAcessoEscritorio() {
        int esperados = portasPeers.size();   // número de peers configurados
        if (esperados == 0) {
            entrarNoEscritorio();
            return;
        }

        log("MUTEX: solicitando acesso ao Escritório...");
        synchronized (this) {
            estadoMutex = EstadoMutex.WANTED;
            eventoInterno();
            lamportReq  = lamport;
            latchREPs   = new CountDownLatch(esperados);
        }

        // Envia REQ_MUTEX para cada peer via gRPC (assíncrono para não bloquear)
        for (Map.Entry<String, Integer> peer : portasPeers.entrySet()) {
            String peerNome  = peer.getKey();
            int    peerPorta = peer.getValue();
            new Thread(() -> enviarReqMutexPeer(peerNome, peerPorta), nome + "-req-" + peerNome).start();
        }

        log("MUTEX: REQ enviado  L_req=" + lamportReq
            + "  aguardando " + esperados + " REPs...");

        try {
            boolean ok = latchREPs.await(30, TimeUnit.SECONDS);
            if (!ok) {
                log("MUTEX: timeout aguardando REPs — cancelando requisição");
                synchronized (this) { estadoMutex = EstadoMutex.RELEASED; latchREPs = null; }
                return;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }

        entrarNoEscritorio();
    }

    /**
     * Envia SolicitarMutex para um peer via gRPC bloqueante.
     * O RPC só retorna quando o peer concede o REP (pode bloquear por tempo indeterminado
     * enquanto o peer estiver em HELD — isso é correto no Ricart-Agrawala).
     */
    private void enviarReqMutexPeer(String peerNome, int peerPorta) {
        ManagedChannel canal = ManagedChannelBuilder
                .forAddress("127.0.0.1", peerPorta)
                .usePlaintext()
                .build();
        try {
            AnimatronicServiceGrpc.AnimatronicServiceBlockingStub stub =
                    AnimatronicServiceGrpc.newBlockingStub(canal)
                    .withDeadlineAfter(60, TimeUnit.SECONDS);

            int l; Map<String, Integer> v;
            synchronized (this) { l = lamportReq; v = new LinkedHashMap<>(vetorial); }

            MutexRequest req = MutexRequest.newBuilder()
                    .setRemetente(nome)
                    .setLamportReq(l)
                    .setRelogioVetorial(toProtoVetorial(v))
                    .build();

            MutexResponse resp = stub.solicitarMutex(req);

            // Atualiza relógios ao receber REP
            synchronized (this) {
                lamport = Math.max(lamport, resp.getRelogioLamport()) + 1;
                resp.getRelogioVetorial().getEntradasMap().forEach(
                        (k, val) -> vetorial.merge(k, val, Math::max));
                vetorial.merge(nome, 1, Integer::sum);
            }

            CountDownLatch latch = latchREPs;
            if (estadoMutex == EstadoMutex.WANTED && latch != null) {
                latch.countDown();
                log("MUTEX: REP recebido de " + peerNome
                    + "  (faltam " + latch.getCount() + ")");
            }
        } catch (Exception e) {
            log("MUTEX: erro ao contactar peer " + peerNome + ": " + e.getMessage());
            // Desconta mesmo em falha para não travar indefinidamente
            CountDownLatch latch = latchREPs;
            if (latch != null) latch.countDown();
        } finally {
            canal.shutdown();
        }
    }

    private synchronized void entrarNoEscritorio() {
        estadoMutex = EstadoMutex.HELD;
        localizacao  = "Escritório";
        eventoInterno();
        log("MUTEX: ENTROU no Escritório (seção crítica)  L=" + lamport + " V=" + vetorial);
    }

    private void liberarEscritorio() {
        List<StreamObserver<MutexResponse>> fila;
        int l; Map<String, Integer> v;
        synchronized (this) {
            estadoMutex = EstadoMutex.RELEASED;
            eventoInterno();
            fila = new ArrayList<>(filaEspera);
            filaEspera.clear();
            l = lamport;
            v = new LinkedHashMap<>(vetorial);
            log("MUTEX: saiu do Escritório — notificando fila: "
                + fila.size() + " pendente(s)  L=" + lamport);
        }
        // Completa cada RPC bloqueado (fora do synchronized)
        MutexResponse rep = MutexResponse.newBuilder()
                .setRemetente(nome)
                .setRelogioLamport(l)
                .setRelogioVetorial(toProtoVetorial(v))
                .build();
        for (StreamObserver<MutexResponse> obs : fila) {
            obs.onNext(rep);
            obs.onCompleted();
        }
    }

    // =========================================================================
    //  RELÓGIOS LÓGICOS
    // =========================================================================
    private synchronized void eventoInterno() {
        lamport++;
        vetorial.merge(nome, 1, Integer::sum);
    }

    private synchronized void eventoEnvio() {
        lamport++;
        vetorial.merge(nome, 1, Integer::sum);
    }

    private synchronized void eventoRecebimento(int lRemoto, Map<String, Integer> vRemoto) {
        lamport = Math.max(lamport, lRemoto) + 1;
        for (Map.Entry<String, Integer> e : vRemoto.entrySet())
            vetorial.merge(e.getKey(), e.getValue(), Math::max);
        vetorial.merge(nome, 1, Integer::sum);
    }

    // =========================================================================
    //  PROCESSAMENTO DE COMANDOS DA CENTRAL
    // =========================================================================
    private void processarComando(String cmd) {
        if (cmd == null || "PROSSEGUIR".equals(cmd)) return;

        if (cmd.startsWith("GOTO:")) {
            String destino = cmd.substring(5);
            if ("Escritório".equals(destino) && !"Escritório".equals(localizacao)) {
                new Thread(() -> {
                    solicitarAcessoEscritorio();
                    try { Thread.sleep(5000); } catch (InterruptedException ignored) {}
                    liberarEscritorio();
                }, nome + "-mutex-goto").start();
            } else {
                synchronized (this) { localizacao = destino; eventoInterno(); }
                log("Movido por comando para: " + destino + "  (L=" + lamport + ")");
            }
        } else if ("RESTART".equals(cmd)) {
            if (possuido) {
                if (new Random().nextDouble() > 0.20) {
                    possuido = false;
                    synchronized (this) { eventoInterno(); }
                    log("Reiniciado com sucesso!  (L=" + lamport + ")");
                } else {
                    log("Falha ao reiniciar — ainda possuído.  (L=" + lamport + ")");
                }
            } else {
                log("Comando RESTART recebido, mas não está possuído.  (L=" + lamport + ")");
            }
        }
    }

    // =========================================================================
    //  MAPA DE MOVIMENTAÇÃO
    // =========================================================================
    private static final String[] SALAS = {
        "Refeitório", "Palco", "Backstage", "Covo do Pirata",
        "Almoxarifado", "Corredor Oeste", "Escritório",
        "Corredor Leste", "Cozinha", "Banheiros"
    };
    private static final int[][] MAPA = {
        {1,1,1,1,0,1,0,1,0,1},{1,1,0,0,0,0,0,0,0,0},{1,0,1,0,0,0,0,0,0,0},
        {1,0,0,1,0,0,0,0,0,0},{0,0,0,0,1,1,0,0,0,0},{1,0,0,0,1,1,1,0,0,0},
        {0,0,0,0,0,1,1,1,0,0},{1,0,0,0,0,0,1,1,1,0},{0,0,0,0,0,0,0,1,1,0},
        {1,0,0,0,0,0,0,0,0,1}
    };

    public String move(String local) {
        int atual = -1;
        for (int i = 0; i < SALAS.length; i++)
            if (SALAS[i].equals(local)) { atual = i; break; }
        if (atual == -1) return local;

        List<Integer> viz = new ArrayList<>();
        for (int i = 0; i < SALAS.length; i++)
            if (MAPA[atual][i] == 1 && i != atual) viz.add(i);
        return viz.isEmpty() ? local : SALAS[viz.get(new Random().nextInt(viz.size()))];
    }

    // =========================================================================
    //  LOG
    // =========================================================================
    private void log(String msg) {
        int l; Map<String, Integer> v;
        synchronized (this) { l = lamport; v = new LinkedHashMap<>(vetorial); }
        System.out.println("[" + nome + "]  L=" + l + "  V=" + v + "\n"
                + "          -> " + msg + "\n"
                + "          -----------------------------------------------------------------------------------------");
    }

    // =========================================================================
    //  UTILITÁRIO PROTO
    // =========================================================================
    private static RelogioVetorial toProtoVetorial(Map<String, Integer> v) {
        return RelogioVetorial.newBuilder().putAllEntradas(v).build();
    }

    // =========================================================================
    //  MAIN
    //
    //  Parâmetros coletados via diálogo:
    //    1. Nome do animatrônico (ex: Freddy)
    //    2. Índice único (0, 1, 2, 3...) — define a porta gRPC = 9000 + índice
    //    3. Peers: para cada peer, informa nome e índice (porta = 9000 + índice_peer)
    //
    //  Exemplo para 2 animatrônicos:
    //    Freddy: índice=0 → porta 9000; peer: Bonnie índice=1
    //    Bonnie: índice=1 → porta 9001; peer: Freddy índice=0
    // =========================================================================
    public static void main(String[] args) throws IOException {
        String nome = JOptionPane.showInputDialog(null,
                "Nome do animatrônico (ex: Freddy, Bonnie, Chica, Foxy):",
                "Iniciar Animatrônico", JOptionPane.PLAIN_MESSAGE);
        if (nome == null || nome.trim().isEmpty()) return;
        nome = nome.trim();

        String idxStr = JOptionPane.showInputDialog(null,
                "Índice único deste animatrônico (0, 1, 2, ...):\n"
                + "Porta gRPC será " + BASE_PORT + " + índice",
                "Configuração", JOptionPane.PLAIN_MESSAGE);
        int indice = 0;
        try { indice = Integer.parseInt(idxStr.trim()); } catch (Exception ignored) {}

        String peersStr = JOptionPane.showInputDialog(null,
                "Informe os peers no formato  nome:índice  separados por vírgula.\n"
                + "Ex: Bonnie:1,Chica:2\n"
                + "(deixe em branco se for o único animatrônico)",
                "Peers", JOptionPane.PLAIN_MESSAGE);

        Map<String, Integer> portasPeers = new LinkedHashMap<>();
        if (peersStr != null && !peersStr.trim().isEmpty()) {
            for (String par : peersStr.trim().split(",")) {
                String[] kv = par.trim().split(":");
                if (kv.length == 2) {
                    try {
                        portasPeers.put(kv[0].trim(), BASE_PORT + Integer.parseInt(kv[1].trim()));
                    } catch (NumberFormatException ignored) {}
                }
            }
        }

        Animatronic a = new Animatronic(nome, 1 + portasPeers.size(), indice, portasPeers);
        a.ligar();
        a.registrarNoGerenciador();
    }
}
