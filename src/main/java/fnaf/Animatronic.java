package fnaf;

import fnaf.proto.*;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;

import javax.swing.JOptionPane;
import java.io.IOException;
import java.net.ServerSocket;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * Animatrônico — nó distribuído do micromundo FNaF.
 *
 * INICIALIZAÇÃO SIMPLIFICADA
 * ──────────────────────────
 * O usuário informa apenas o nome. Todo o resto é automático:
 *   • A porta gRPC é escolhida dinamicamente (primeira livre acima de 9000).
 *   • Os peers são descobertos consultando ListarAnimatronicos no Gerenciador
 *     logo antes de cada rodada de Ricart-Agrawala, sem configuração manual.
 *
 * RELÓGIO DE LAMPORT
 *   Evento interno    : L++
 *   Evento de envio   : L++ antes de montar a mensagem
 *   Evento de recv    : L = max(L_local, L_remoto) + 1
 *
 * RELÓGIO VETORIAL
 *   Envio      : V[self]++, embarca V na mensagem
 *   Recebimento: V[i] = max(V[i]_local, V[i]_remoto) ∀i; depois V[self]++
 *
 * EXCLUSÃO MÚTUA — RICART-AGRAWALA
 *   Recurso compartilhado: sala "Escritório".
 *   Peers consultados dinamicamente no Gerenciador antes de cada REQ.
 */
public class Animatronic {

    private static final int GER_PORT  = 3322;
    private static final int CICLO_MS  = 10_000;

    private static final Logger logger = Logger.getLogger(Animatronic.class.getName());

    // ---- Identidade ---------------------------------------------------------
    public  final String nome;
    private final int    portaGrpc;   // escolhida automaticamente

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
    private final List<StreamObserver<MutexResponse>> filaEspera = new ArrayList<>();
    private volatile CountDownLatch latchREPs = null;

    // =========================================================================
    //  CONSTRUTOR
    // =========================================================================
    public Animatronic(String nome, int portaGrpc) {
        this.nome      = nome;
        this.portaGrpc = portaGrpc;
        this.bateria   = 100;
        this.localizacao = "Foxy".equals(nome) ? "Covo do Pirata" : "Palco";
        vetorial.put(nome, 0);
    }

    public void ligar() throws IOException {
        iniciarServidorGrpc();
        registrarNoGerenciador();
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
        Runtime.getRuntime().addShutdownHook(new Thread(server::shutdown));
    }

    // =========================================================================
    //  AnimatronicServiceImpl — recebe REQ_MUTEX de peers
    // =========================================================================
    class AnimatronicServiceImpl extends AnimatronicServiceGrpc.AnimatronicServiceImplBase {
        @Override
        public void solicitarMutex(MutexRequest req,
                                   StreamObserver<MutexResponse> obs) {
            String remetente = req.getRemetente();
            int    lRemoto   = req.getLamportReq();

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
                    filaEspera.add(obs);
                    log("MUTEX: REQ de " + remetente + " enfileirado");
                }
            }

            if (!deveEsperar) {
                log("MUTEX: respondendo REP imediato para " + remetente);
                enviarRepMutex(obs);
            }
        }

        private void enviarRepMutex(StreamObserver<MutexResponse> obs) {
            int l; Map<String, Integer> v;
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
                                .setNome(nome).setInfo(info)
                                .setRelogioLamport(l)
                                .setRelogioVetorial(toProtoVetorial(v))
                                .build();

                        log("STATUS enviado -> Central  (L=" + l + ")");
                        ComandoResponse resp = stub.enviarStatus(req);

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
                .forAddress("127.0.0.1", GER_PORT).usePlaintext().build();
        try {
            GerenciadorServiceGrpc.GerenciadorServiceBlockingStub stub =
                    GerenciadorServiceGrpc.newBlockingStub(canal);
            int l; Map<String, Integer> v;
            synchronized (this) { eventoEnvio(); l = lamport; v = new LinkedHashMap<>(vetorial); }
            return stub.lookup(LookupRequest.newBuilder()
                    .setRemetente(nome).setRelogioLamport(l)
                    .setRelogioVetorial(toProtoVetorial(v)).build()).getEndereco();
        } catch (Exception e) { return ""; }
        finally { canal.shutdown(); }
    }

    // =========================================================================
    //  REGISTRO NO GERENCIADOR (gRPC)
    // =========================================================================
    private void registrarNoGerenciador() {
        ManagedChannel canal = ManagedChannelBuilder
                .forAddress("127.0.0.1", GER_PORT).usePlaintext().build();
        try {
            GerenciadorServiceGrpc.GerenciadorServiceBlockingStub stub =
                    GerenciadorServiceGrpc.newBlockingStub(canal);
            int l; Map<String, Integer> v;
            synchronized (this) { eventoEnvio(); l = lamport; v = new LinkedHashMap<>(vetorial); }
            stub.registrar(RegistroRequest.newBuilder()
                    .setNome(nome).setEndereco("127.0.0.1:" + portaGrpc)
                    .setRelogioLamport(l).setRelogioVetorial(toProtoVetorial(v)).build());
            log("Registrado no Gerenciador como 127.0.0.1:" + portaGrpc);
        } catch (Exception e) {
            log("Erro ao registrar no Gerenciador: " + e.getMessage());
        } finally { canal.shutdown(); }
    }

    // =========================================================================
    //  DESCOBERTA DE PEERS VIA GERENCIADOR
    //  Chamado imediatamente antes de iniciar o protocolo Ricart-Agrawala,
    //  garantindo que peers iniciados depois de mim também sejam incluídos.
    // =========================================================================
    private Map<String, Integer> descobrirPeers() {
        ManagedChannel canal = ManagedChannelBuilder
                .forAddress("127.0.0.1", GER_PORT).usePlaintext().build();
        Map<String, Integer> peers = new LinkedHashMap<>();
        try {
            GerenciadorServiceGrpc.GerenciadorServiceBlockingStub stub =
                    GerenciadorServiceGrpc.newBlockingStub(canal);
            ListarAnimatronicosResponse resp =
                    stub.listarAnimatronicos(ListarAnimatronicosRequest.newBuilder().build());
            for (int i = 0; i < resp.getListaCount(); i++) {
                AnimatronicInfo info = resp.getLista(i);
                if (!info.getNome().equals(nome)) {
                    // endereço = "host:porta"
                    int porta = Integer.parseInt(info.getEndereco().split(":")[1]);
                    peers.put(info.getNome(), porta);
                }
            }
            log("Peers descobertos: " + peers);
        } catch (Exception e) {
            log("Aviso: não foi possível listar peers: " + e.getMessage());
        } finally { canal.shutdown(); }
        return peers;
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
            synchronized (this) { localizacao = proximo; eventoInterno(); }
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
        // Descobre peers no momento do pedido (captura quem já está registrado)
        Map<String, Integer> peers = descobrirPeers();
        int esperados = peers.size();

        if (esperados == 0) {
            entrarNoEscritorio();
            return;
        }

        log("MUTEX: solicitando acesso ao Escritório... (" + esperados + " peers)");
        synchronized (this) {
            estadoMutex = EstadoMutex.WANTED;
            eventoInterno();
            lamportReq  = lamport;
            latchREPs   = new CountDownLatch(esperados);
        }

        for (Map.Entry<String, Integer> peer : peers.entrySet()) {
            String peerNome  = peer.getKey();
            int    peerPorta = peer.getValue();
            new Thread(() -> enviarReqMutexPeer(peerNome, peerPorta),
                    nome + "-req-" + peerNome).start();
        }

        log("MUTEX: REQ enviado  L_req=" + lamportReq + "  aguardando " + esperados + " REPs...");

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

    private void enviarReqMutexPeer(String peerNome, int peerPorta) {
        ManagedChannel canal = ManagedChannelBuilder
                .forAddress("127.0.0.1", peerPorta).usePlaintext().build();
        try {
            AnimatronicServiceGrpc.AnimatronicServiceBlockingStub stub =
                    AnimatronicServiceGrpc.newBlockingStub(canal)
                            .withDeadlineAfter(60, TimeUnit.SECONDS);

            int l; Map<String, Integer> v;
            synchronized (this) { l = lamportReq; v = new LinkedHashMap<>(vetorial); }

            MutexResponse resp = stub.solicitarMutex(MutexRequest.newBuilder()
                    .setRemetente(nome).setLamportReq(l)
                    .setRelogioVetorial(toProtoVetorial(v)).build());

            synchronized (this) {
                lamport = Math.max(lamport, resp.getRelogioLamport()) + 1;
                resp.getRelogioVetorial().getEntradasMap().forEach(
                        (k, val) -> vetorial.merge(k, val, Math::max));
                vetorial.merge(nome, 1, Integer::sum);
            }

            CountDownLatch latch = latchREPs;
            if (estadoMutex == EstadoMutex.WANTED && latch != null) {
                latch.countDown();
                log("MUTEX: REP recebido de " + peerNome + "  (faltam " + latch.getCount() + ")");
            }
        } catch (Exception e) {
            log("MUTEX: erro ao contactar peer " + peerNome + ": " + e.getMessage());
            CountDownLatch latch = latchREPs;
            if (latch != null) latch.countDown();
        } finally { canal.shutdown(); }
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
            l = lamport; v = new LinkedHashMap<>(vetorial);
            log("MUTEX: saiu do Escritório — notificando " + fila.size() + " pendente(s)  L=" + lamport);
        }
        MutexResponse rep = MutexResponse.newBuilder()
                .setRemetente(nome).setRelogioLamport(l)
                .setRelogioVetorial(toProtoVetorial(v)).build();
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
    //  ESCOLHA AUTOMÁTICA DE PORTA LIVRE
    // =========================================================================
    private static int portaLivre(int inicio) {
        for (int p = inicio; p < inicio + 100; p++) {
            try (ServerSocket s = new ServerSocket(p)) { return p; }
            catch (IOException ignored) {}
        }
        throw new RuntimeException("Nenhuma porta livre encontrada a partir de " + inicio);
    }

    // =========================================================================
    //  MAIN — usuário informa apenas o nome
    // =========================================================================
    public static void main(String[] args) throws IOException {
        String nome = JOptionPane.showInputDialog(null,
                "Nome do animatrônico (ex: Freddy, Bonnie, Chica, Foxy):",
                "Iniciar Animatrônico", JOptionPane.PLAIN_MESSAGE);
        if (nome == null || nome.trim().isEmpty()) return;
        nome = nome.trim();

        int porta = portaLivre(9000);
        System.out.println("[" + nome + "] Porta gRPC escolhida automaticamente: " + porta);

        new Animatronic(nome, porta).ligar();
    }
}