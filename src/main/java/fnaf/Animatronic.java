package fnaf;

import fnaf.proto.*;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;

import javax.swing.*;
import javax.swing.border.*;
import java.awt.*;
import java.io.IOException;
import java.net.ServerSocket;
import java.util.*;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

public class Animatronic {

    private static final int    GER_PORT = 3322;
    private static final int    CICLO_MS = 3_000;
    private static final String HOST     = System.getProperty("HOST",
            System.getenv("HOST") != null ? System.getenv("HOST") : "192.168.0.5");

    private static final Logger logger = Logger.getLogger(Animatronic.class.getName());

    // Cores
    private static final Color C_FUNDO      = new Color(13,  13,  13);
    private static final Color C_PAINEL     = new Color(26,  26,  26);
    private static final Color C_BORDA      = new Color(61,  61,  61);
    private static final Color C_TEXTO      = new Color(204, 204, 204);
    private static final Color C_BRANCO     = new Color(255, 255, 255);
    private static final Color C_VERMELHO   = new Color(204, 34,  0);
    private static final Color C_VERM_CL    = new Color(255, 68,  34);
    private static final Color C_AMARELO    = new Color(255, 170, 0);
    private static final Color C_VERDE      = new Color(68,  204, 136);
    private static final Color C_AZUL       = new Color(68,  153, 255);
    private static final Color C_ROXO       = new Color(170, 102, 255);
    private static final Color C_LOG_FUNDO  = new Color(10,  10,  10);

    // Identidade
    public  final String nome;
    private final int    portaGrpc;

    // Estado
    private volatile int     bateria;
    private volatile String  localizacao;
    private volatile boolean possuido = false;
    private volatile String  ultimoComando = "—";

    // Relogios
    private int lamport = 0;
    private final Map<String, Integer> vetorial = new LinkedHashMap<>();

    // Ricart-Agrawala
    private enum EstadoMutex { RELEASED, WANTED, HELD }
    private volatile EstadoMutex estadoMutex = EstadoMutex.RELEASED;
    private int lamportReq = 0;
    private final List<StreamObserver<MutexResponse>> filaEspera = new ArrayList<>();
    private volatile CountDownLatch latchREPs = null;

    // UI
    private JFrame    janela;
    private JPanel    painelPossessao;
    private JLabel    lblBateria, lblLocalizacao, lblEstado, lblMutex;
    private JLabel    lblLamport, lblVetorial, lblComando;
    private JTextPane areaLog;

    public Animatronic(String nome, int portaGrpc) {
        this.nome        = nome;
        this.portaGrpc   = portaGrpc;
        this.bateria     = 100;
        this.localizacao = "Foxy".equals(nome) ? "Covo do Pirata" : "Palco";
        vetorial.put(nome, 0);
    }

    public void ligar() throws IOException {
        SwingUtilities.invokeLater(this::construirUI);
        iniciarServidorGrpc();
        registrarNoGerenciador();
        new Thread(this::cicloRelatorio, nome + "-central").start();
    }

    // =========================================================================
    // UI
    // =========================================================================
    private void construirUI() {
        janela = new JFrame("FNAF — " + nome);
        janela.setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        janela.setSize(480, 720);
        janela.setLocationRelativeTo(null);
        janela.setResizable(false);

        JLayeredPane camadas = new JLayeredPane();
        camadas.setPreferredSize(new Dimension(480, 720));
        janela.setContentPane(camadas);

        // Conteudo principal
        JPanel conteudo = new JPanel();
        conteudo.setLayout(new BoxLayout(conteudo, BoxLayout.Y_AXIS));
        conteudo.setBackground(C_FUNDO);
        conteudo.setBounds(0, 0, 480, 720);
        camadas.add(conteudo, JLayeredPane.DEFAULT_LAYER);

        conteudo.add(Box.createVerticalStrut(10));
        conteudo.add(criarHeader());
        conteudo.add(Box.createVerticalStrut(10));
        conteudo.add(criarGridCards());
        conteudo.add(Box.createVerticalStrut(8));
        conteudo.add(criarCardRelogios());
        conteudo.add(Box.createVerticalStrut(8));
        conteudo.add(criarCardComando());
        conteudo.add(Box.createVerticalStrut(8));
        conteudo.add(criarLabelSecao("LOG DE EVENTOS"));
        conteudo.add(Box.createVerticalStrut(4));
        conteudo.add(criarAreaLog());
        conteudo.add(Box.createVerticalStrut(10));

        // Tela preta de possessao
        painelPossessao = new JPanel(new GridBagLayout());
        painelPossessao.setBackground(Color.BLACK);
        painelPossessao.setBounds(0, 0, 480, 720);
        painelPossessao.setVisible(false);
        camadas.add(painelPossessao, JLayeredPane.POPUP_LAYER);

        janela.setVisible(true);
        atualizarUI();
    }

    private JPanel criarHeader() {
        JPanel p = new JPanel(new BorderLayout());
        p.setBackground(new Color(42, 0, 0));
        p.setBorder(new CompoundBorder(
                new MatteBorder(0, 12, 0, 12, C_FUNDO),
                new CompoundBorder(new LineBorder(C_VERMELHO, 1, true),
                        new EmptyBorder(10, 14, 10, 14))));
        p.setMaximumSize(new Dimension(480, 70));

        JLabel nomeLbl = new JLabel(nome);
        nomeLbl.setFont(new Font("SansSerif", Font.BOLD, 22));
        nomeLbl.setForeground(C_BRANCO);

        JLabel sub = new JLabel("● Conectado — " + HOST);
        sub.setFont(new Font("SansSerif", Font.PLAIN, 11));
        sub.setForeground(C_VERDE);

        JPanel esq = new JPanel();
        esq.setOpaque(false);
        esq.setLayout(new BoxLayout(esq, BoxLayout.Y_AXIS));
        esq.add(nomeLbl);
        esq.add(sub);

        JLabel porta = new JLabel(":" + portaGrpc);
        porta.setFont(new Font("Monospaced", Font.PLAIN, 11));
        porta.setForeground(new Color(100, 100, 100));

        p.add(esq, BorderLayout.WEST);
        p.add(porta, BorderLayout.EAST);
        return p;
    }

    private JPanel criarGridCards() {
        JPanel grid = new JPanel(new GridLayout(2, 2, 8, 8));
        grid.setOpaque(false);
        grid.setBorder(new EmptyBorder(0, 12, 0, 12));
        grid.setMaximumSize(new Dimension(480, 180));

        lblBateria     = new JLabel("100%");
        lblLocalizacao = new JLabel("Palco");
        lblEstado      = new JLabel("Normal");
        lblMutex       = new JLabel("RELEASED");

        grid.add(criarCard("\uD83D\uDD0B", "Bateria",     lblBateria,     C_VERDE));
        grid.add(criarCard("\uD83D\uDCCD", "Localizacao", lblLocalizacao, C_AZUL));
        grid.add(criarCard("\u2705",        "Estado",      lblEstado,      C_VERDE));
        grid.add(criarCard("\uD83D\uDD12", "Mutex",       lblMutex,       C_TEXTO));
        return grid;
    }

    private JPanel criarCard(String emoji, String titulo, JLabel valorLabel, Color cor) {
        JPanel p = new JPanel();
        p.setLayout(new BoxLayout(p, BoxLayout.Y_AXIS));
        p.setBackground(C_PAINEL);
        p.setBorder(new CompoundBorder(new LineBorder(C_BORDA, 1, true), new EmptyBorder(10, 8, 10, 8)));

        JLabel emj = new JLabel(emoji, SwingConstants.CENTER);
        emj.setFont(new Font("Segoe UI Emoji", Font.PLAIN, 22));
        emj.setAlignmentX(Component.CENTER_ALIGNMENT);

        JLabel tit = new JLabel(titulo, SwingConstants.CENTER);
        tit.setFont(new Font("SansSerif", Font.PLAIN, 10));
        tit.setForeground(C_TEXTO);
        tit.setAlignmentX(Component.CENTER_ALIGNMENT);

        valorLabel.setFont(new Font("SansSerif", Font.BOLD, 13));
        valorLabel.setForeground(cor);
        valorLabel.setHorizontalAlignment(SwingConstants.CENTER);
        valorLabel.setAlignmentX(Component.CENTER_ALIGNMENT);

        p.add(emj);
        p.add(Box.createVerticalStrut(3));
        p.add(tit);
        p.add(Box.createVerticalStrut(3));
        p.add(valorLabel);
        return p;
    }

    private JPanel criarCardRelogios() {
        JPanel p = new JPanel(new BorderLayout(12, 0));
        p.setBackground(new Color(13, 26, 42));
        p.setBorder(new CompoundBorder(
                new MatteBorder(0, 12, 0, 12, C_FUNDO),
                new CompoundBorder(new LineBorder(new Color(26, 58, 92), 1, true),
                        new EmptyBorder(10, 12, 10, 12))));
        p.setMaximumSize(new Dimension(480, 70));

        JLabel titulo = new JLabel("RELOGIOS LOGICOS");
        titulo.setFont(new Font("SansSerif", Font.BOLD, 11));
        titulo.setForeground(C_AZUL);

        lblLamport = new JLabel("0");
        lblLamport.setFont(new Font("Monospaced", Font.BOLD, 28));
        lblLamport.setForeground(C_AMARELO);

        JPanel esq = new JPanel();
        esq.setOpaque(false);
        esq.setLayout(new BoxLayout(esq, BoxLayout.Y_AXIS));
        JLabel lL = new JLabel("Lamport");
        lL.setFont(new Font("SansSerif", Font.PLAIN, 10));
        lL.setForeground(C_TEXTO);
        esq.add(lL); esq.add(lblLamport);

        lblVetorial = new JLabel("{ }");
        lblVetorial.setFont(new Font("Monospaced", Font.PLAIN, 11));
        lblVetorial.setForeground(C_AZUL);

        JPanel dir = new JPanel();
        dir.setOpaque(false);
        dir.setLayout(new BoxLayout(dir, BoxLayout.Y_AXIS));
        JLabel lV = new JLabel("Vetorial");
        lV.setFont(new Font("SansSerif", Font.PLAIN, 10));
        lV.setForeground(C_TEXTO);
        dir.add(lV); dir.add(lblVetorial);

        JPanel row = new JPanel(new FlowLayout(FlowLayout.LEFT, 20, 0));
        row.setOpaque(false);
        row.add(esq); row.add(dir);

        p.add(titulo, BorderLayout.NORTH);
        p.add(row,    BorderLayout.CENTER);
        return p;
    }

    private JPanel criarCardComando() {
        JPanel p = new JPanel(new FlowLayout(FlowLayout.LEFT, 10, 8));
        p.setBackground(C_PAINEL);
        p.setBorder(new CompoundBorder(
                new MatteBorder(0, 12, 0, 12, C_FUNDO),
                new CompoundBorder(new LineBorder(C_BORDA, 1, true), new EmptyBorder(4, 10, 4, 10))));
        p.setMaximumSize(new Dimension(480, 52));

        JLabel icone = new JLabel("\uD83D\uDCE1");
        icone.setFont(new Font("Segoe UI Emoji", Font.PLAIN, 16));

        JPanel col = new JPanel();
        col.setOpaque(false);
        col.setLayout(new BoxLayout(col, BoxLayout.Y_AXIS));
        JLabel tit = new JLabel("Ultimo comando");
        tit.setFont(new Font("SansSerif", Font.PLAIN, 10));
        tit.setForeground(C_TEXTO);
        lblComando = new JLabel("—");
        lblComando.setFont(new Font("SansSerif", Font.BOLD, 14));
        lblComando.setForeground(C_AMARELO);
        col.add(tit); col.add(lblComando);

        p.add(icone); p.add(col);
        return p;
    }

    private JPanel criarLabelSecao(String texto) {
        JPanel p = new JPanel(new FlowLayout(FlowLayout.LEFT, 12, 0));
        p.setOpaque(false);
        p.setMaximumSize(new Dimension(480, 22));
        JLabel l = new JLabel(texto);
        l.setFont(new Font("SansSerif", Font.BOLD, 11));
        l.setForeground(C_TEXTO);
        p.add(l);
        return p;
    }

    private JScrollPane criarAreaLog() {
        areaLog = new JTextPane();
        areaLog.setEditable(false);
        areaLog.setBackground(C_LOG_FUNDO);
        areaLog.setForeground(C_TEXTO);
        areaLog.setFont(new Font("Monospaced", Font.PLAIN, 10));
        areaLog.setBorder(new EmptyBorder(6, 8, 6, 8));

        JScrollPane scroll = new JScrollPane(areaLog);
        scroll.setBorder(new CompoundBorder(
                new MatteBorder(0, 12, 0, 12, C_FUNDO),
                new LineBorder(C_BORDA, 1)));
        scroll.setMaximumSize(new Dimension(480, 999));
        scroll.setHorizontalScrollBarPolicy(ScrollPaneConstants.HORIZONTAL_SCROLLBAR_NEVER);
        scroll.getVerticalScrollBar().setUnitIncrement(12);
        return scroll;
    }

    private void atualizarUI() {
        SwingUtilities.invokeLater(() -> {
            if (janela == null) return;
            int bat = bateria;
            String loc = localizacao;
            boolean pos = possuido;
            EstadoMutex mx; int l; Map<String, Integer> v;
            synchronized (this) { mx = estadoMutex; l = lamport; v = new LinkedHashMap<>(vetorial); }

            // Bateria
            Color batCor = bat > 50 ? C_VERDE : bat > 20 ? C_AMARELO : C_VERM_CL;
            lblBateria.setText(bat + "%");
            lblBateria.setForeground(batCor);

            // Localizacao
            lblLocalizacao.setText("<html><center>" + loc + "</center></html>");

            // Estado
            lblEstado.setText(pos ? "POSSUIDO" : "Normal");
            lblEstado.setForeground(pos ? C_VERM_CL : C_VERDE);

            // Mutex
            Color mxCor = mx == EstadoMutex.HELD ? C_VERM_CL
                    : mx == EstadoMutex.WANTED ? C_AMARELO : C_TEXTO;
            lblMutex.setText(mx.name());
            lblMutex.setForeground(mxCor);

            // Relogios
            lblLamport.setText(String.valueOf(l));
            StringBuilder sb = new StringBuilder("<html>");
            v.forEach((k, val) -> sb.append(k).append("=").append(val).append("&nbsp;&nbsp;"));
            lblVetorial.setText(sb.append("</html>").toString());

            // Comando
            lblComando.setText(ultimoComando);

            // Tela de possessao
            painelPossessao.setVisible(pos);
            janela.repaint();
        });
    }

    // =========================================================================
    // LOG
    // =========================================================================
    private enum TipoLog { INFO, COMANDO, MUTEX, ERRO }

    private void log(String msg) { log(msg, TipoLog.INFO); }

    private void log(String msg, TipoLog tipo) {
        int l; Map<String, Integer> v;
        synchronized (this) { l = lamport; v = new LinkedHashMap<>(vetorial); }
        System.out.println("[" + nome + "] L=" + l + " V=" + v + " -> " + msg);

        String prefix = switch (tipo) {
            case COMANDO -> "CMD   ";
            case MUTEX   -> "MUTEX ";
            case ERRO    -> "ERRO  ";
            default      -> "INFO  ";
        };
        Color cor = switch (tipo) {
            case COMANDO -> C_AMARELO;
            case MUTEX   -> C_ROXO;
            case ERRO    -> C_VERM_CL;
            default      -> C_VERDE;
        };

        java.time.LocalTime now = java.time.LocalTime.now();
        String linha = String.format("[%02d:%02d:%02d]  %s  %s\n",
                now.getHour(), now.getMinute(), now.getSecond(), prefix, msg);

        SwingUtilities.invokeLater(() -> {
            if (areaLog == null) return;
            try {
                javax.swing.text.StyledDocument doc = areaLog.getStyledDocument();
                javax.swing.text.Style style = areaLog.addStyle("s", null);
                javax.swing.text.StyleConstants.setForeground(style, cor);
                javax.swing.text.StyleConstants.setFontFamily(style, "Monospaced");
                javax.swing.text.StyleConstants.setFontSize(style, 10);
                doc.insertString(doc.getLength(), linha, style);
                areaLog.setCaretPosition(doc.getLength());
                // Limitar 200 linhas
                String txt = doc.getText(0, doc.getLength());
                String[] linhas = txt.split("\n");
                if (linhas.length > 200) {
                    int rem = 0;
                    for (int i = 0; i < linhas.length - 200; i++) rem += linhas[i].length() + 1;
                    doc.remove(0, rem);
                }
            } catch (Exception ignored) {}
        });
        atualizarUI();
    }

    // =========================================================================
    // SERVIDOR gRPC
    // =========================================================================
    private void iniciarServidorGrpc() throws IOException {
        Server server = ServerBuilder.forPort(portaGrpc)
                .addService(new AnimatronicServiceImpl()).build().start();
        Runtime.getRuntime().addShutdownHook(new Thread(server::shutdown));
    }

    class AnimatronicServiceImpl extends AnimatronicServiceGrpc.AnimatronicServiceImplBase {
        @Override
        public void solicitarMutex(MutexRequest req, StreamObserver<MutexResponse> obs) {
            String remetente = req.getRemetente();
            int lRemoto = req.getLamportReq();
            synchronized (Animatronic.this) {
                lamport = Math.max(lamport, lRemoto) + 1;
                vetorial.merge(remetente, lRemoto, Math::max);
                vetorial.merge(nome, 1, Integer::sum);
            }
            boolean deveEsperar;
            synchronized (Animatronic.this) {
                boolean tenhoHeld = estadoMutex == EstadoMutex.HELD;
                boolean tenhoWanted = estadoMutex == EstadoMutex.WANTED;
                boolean euTenhoPrioridade = (lamportReq < lRemoto) ||
                        (lamportReq == lRemoto && nome.compareTo(remetente) < 0);
                deveEsperar = tenhoHeld || (tenhoWanted && euTenhoPrioridade);
                if (deveEsperar) filaEspera.add(obs);
            }
            if (!deveEsperar) {
                log("MUTEX: REP imediato -> " + remetente, TipoLog.MUTEX);
                int l; Map<String, Integer> v;
                synchronized (Animatronic.this) { l = lamport; v = new LinkedHashMap<>(vetorial); }
                obs.onNext(MutexResponse.newBuilder().setRemetente(nome)
                        .setRelogioLamport(l).setRelogioVetorial(toProtoVetorial(v)).build());
                obs.onCompleted();
            } else {
                log("MUTEX: REQ de " + remetente + " enfileirado", TipoLog.MUTEX);
            }
        }
    }

    // =========================================================================
    // CICLO DE RELATORIO
    // =========================================================================
    private void cicloRelatorio() {
        while (true) {
            try {
                String endCentral = consultarGerenciador();
                if (!endCentral.isEmpty()) {
                    String[] partes = endCentral.split(":");
                    ManagedChannel canal = ManagedChannelBuilder
                            .forAddress(partes[0], Integer.parseInt(partes[1]))
                            .usePlaintext().build();
                    try {
                        CentralServiceGrpc.CentralServiceBlockingStub stub =
                                CentralServiceGrpc.newBlockingStub(canal);
                        int l; Map<String, Integer> v; String info;
                        synchronized (this) {
                            eventoEnvio(); l = lamport; v = new LinkedHashMap<>(vetorial);
                            info = possuido ? "POSSUIDO"
                                    : "Bateria: " + bateria + " | Local: " + localizacao
                                    + " | Mutex: " + estadoMutex;
                        }
                        ComandoResponse resp = stub.enviarStatus(StatusRequest.newBuilder()
                                .setNome(nome).setInfo(info).setRelogioLamport(l)
                                .setRelogioVetorial(toProtoVetorial(v)).build());
                        synchronized (this) {
                            eventoRecebimento(resp.getRelogioLamport(),
                                    resp.getRelogioVetorial().getEntradasMap());
                        }
                        String cmd = resp.getComando();
                        ultimoComando = cmd.isBlank() ? "PROSSEGUIR" : cmd;
                        log("RESPOSTA da Central: " + ultimoComando, TipoLog.COMANDO);
                        processarComando(cmd);
                    } finally { canal.shutdown(); }
                }
                if (estadoMutex == EstadoMutex.RELEASED) atualizarEstado();
                Thread.sleep(CICLO_MS);
            } catch (InterruptedException ie) { Thread.currentThread().interrupt(); break; }
            catch (Exception e) {
                log("Erro na conexao: " + e.getMessage(), TipoLog.ERRO);
                try { Thread.sleep(3000); } catch (InterruptedException ignored) {}
            }
        }
    }

    // =========================================================================
    // GERENCIADOR / PEERS
    // =========================================================================
    private String consultarGerenciador() {
        ManagedChannel canal = ManagedChannelBuilder.forAddress(HOST, GER_PORT).usePlaintext().build();
        try {
            synchronized (this) { eventoEnvio(); }
            int l; Map<String, Integer> v;
            synchronized (this) { l = lamport; v = new LinkedHashMap<>(vetorial); }
            return GerenciadorServiceGrpc.newBlockingStub(canal)
                    .lookup(LookupRequest.newBuilder().setRemetente(nome)
                            .setRelogioLamport(l).setRelogioVetorial(toProtoVetorial(v)).build())
                    .getEndereco();
        } catch (Exception e) { return ""; } finally { canal.shutdown(); }
    }

    private void registrarNoGerenciador() {
        ManagedChannel canal = ManagedChannelBuilder.forAddress(HOST, GER_PORT).usePlaintext().build();
        try {
            synchronized (this) { eventoEnvio(); }
            int l; Map<String, Integer> v;
            synchronized (this) { l = lamport; v = new LinkedHashMap<>(vetorial); }
            GerenciadorServiceGrpc.newBlockingStub(canal)
                    .registrar(RegistroRequest.newBuilder().setNome(nome)
                            .setEndereco(HOST + ":" + portaGrpc)
                            .setRelogioLamport(l).setRelogioVetorial(toProtoVetorial(v)).build());
            log("Registrado no Gerenciador como " + HOST + ":" + portaGrpc);
        } catch (Exception e) { log("Erro ao registrar: " + e.getMessage(), TipoLog.ERRO); }
        finally { canal.shutdown(); }
    }

    private Map<String, Integer> descobrirPeers() {
        ManagedChannel canal = ManagedChannelBuilder.forAddress(HOST, GER_PORT).usePlaintext().build();
        Map<String, Integer> peers = new LinkedHashMap<>();
        try {
            ListarAnimatronicosResponse resp = GerenciadorServiceGrpc.newBlockingStub(canal)
                    .listarAnimatronicos(ListarAnimatronicosRequest.newBuilder().build());
            for (int i = 0; i < resp.getListaCount(); i++) {
                AnimatronicInfo info = resp.getLista(i);
                if (!info.getNome().equals(nome)) {
                    int porta = Integer.parseInt(info.getEndereco().split(":")[1]);
                    if (porta > 0) peers.put(info.getNome(), porta);
                }
            }
            log("Peers descobertos: " + peers, TipoLog.MUTEX);
        } catch (Exception e) { log("Aviso: nao foi possivel listar peers: " + e.getMessage(), TipoLog.ERRO); }
        finally { canal.shutdown(); }
        return peers;
    }

    // =========================================================================
    // ESTADO / MOVIMENTO
    // =========================================================================
    private void atualizarEstado() {
        synchronized (this) { bateria = Math.max(0, bateria - 1); eventoInterno(); }
        if (bateria == 0) {
            log("Bateria esgotada — encerrando processo.", TipoLog.ERRO);
            System.exit(0);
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
            atualizarUI();
        }
        if (!possuido && new Random().nextFloat() < 0.05f) {
            possuido = true;
            synchronized (this) { eventoInterno(); }
            log("ATENCAO: " + nome + " foi possuido!", TipoLog.ERRO);
            atualizarUI();
        }
    }

    // =========================================================================
    // RICART-AGRAWALA
    // =========================================================================
    private void solicitarAcessoEscritorio() {
        Map<String, Integer> peers = descobrirPeers();
        int esperados = peers.size();
        if (esperados == 0) { entrarNoEscritorio(); return; }
        log("MUTEX: solicitando acesso... (" + esperados + " peers)", TipoLog.MUTEX);
        synchronized (this) {
            estadoMutex = EstadoMutex.WANTED; eventoInterno();
            localizacao = "Verificando Escritório";
            lamportReq = lamport; latchREPs = new CountDownLatch(esperados);
        }
        atualizarUI();
        for (Map.Entry<String, Integer> peer : peers.entrySet()) {
            String pn = peer.getKey(); int pp = peer.getValue();
            new Thread(() -> enviarReqMutexPeer(pn, pp), nome + "-req-" + pn).start();
        }
        log("MUTEX: REQ enviado L_req=" + lamportReq + " aguardando " + esperados + " REPs...", TipoLog.MUTEX);
        try {
            if (!latchREPs.await(30, TimeUnit.SECONDS)) {
                log("MUTEX: timeout — cancelando", TipoLog.ERRO);
                synchronized (this) { estadoMutex = EstadoMutex.RELEASED; latchREPs = null; }
                atualizarUI(); return;
            }
        } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
        entrarNoEscritorio();
    }

    private void enviarReqMutexPeer(String peerNome, int peerPorta) {
        ManagedChannel canal = ManagedChannelBuilder.forAddress(HOST, peerPorta).usePlaintext().build();
        try {
            AnimatronicServiceGrpc.AnimatronicServiceBlockingStub stub =
                    AnimatronicServiceGrpc.newBlockingStub(canal).withDeadlineAfter(60, TimeUnit.SECONDS);
            int l; Map<String, Integer> v;
            synchronized (this) { l = lamportReq; v = new LinkedHashMap<>(vetorial); }
            MutexResponse resp = stub.solicitarMutex(MutexRequest.newBuilder()
                    .setRemetente(nome).setLamportReq(l).setRelogioVetorial(toProtoVetorial(v)).build());
            synchronized (this) {
                lamport = Math.max(lamport, resp.getRelogioLamport()) + 1;
                resp.getRelogioVetorial().getEntradasMap().forEach((k, val) -> vetorial.merge(k, val, Math::max));
                vetorial.merge(nome, 1, Integer::sum);
            }
            CountDownLatch latch = latchREPs;
            if (estadoMutex == EstadoMutex.WANTED && latch != null) {
                latch.countDown();
                log("MUTEX: REP recebido de " + peerNome + " (faltam " + latch.getCount() + ")", TipoLog.MUTEX);
            }
        } catch (Exception e) {
            log("MUTEX: erro ao contactar " + peerNome + ": " + e.getMessage(), TipoLog.ERRO);
            CountDownLatch latch = latchREPs;
            if (latch != null) latch.countDown();
        } finally { canal.shutdown(); }
    }

    private synchronized void entrarNoEscritorio() {
        estadoMutex = EstadoMutex.HELD;
        localizacao = "Escritório";
        eventoInterno();
        log("MUTEX: ENTROU no Escritório (L=" + lamport + ")", TipoLog.MUTEX);
        atualizarUI();
    }

    private void liberarEscritorio() {
        List<StreamObserver<MutexResponse>> fila;
        int l; Map<String, Integer> v;
        synchronized (this) {
            estadoMutex = EstadoMutex.RELEASED; eventoInterno();
            fila = new ArrayList<>(filaEspera); filaEspera.clear();
            l = lamport; v = new LinkedHashMap<>(vetorial);
            log("MUTEX: saiu do Escritório — notificando " + fila.size() + " pendente(s)", TipoLog.MUTEX);
        }
        atualizarUI();
        MutexResponse rep = MutexResponse.newBuilder().setRemetente(nome)
                .setRelogioLamport(l).setRelogioVetorial(toProtoVetorial(v)).build();
        for (StreamObserver<MutexResponse> obs : fila) { obs.onNext(rep); obs.onCompleted(); }
    }

    // =========================================================================
    // COMANDOS DA CENTRAL
    // =========================================================================
    private void processarComando(String cmd) {
        if (cmd == null || cmd.isBlank() || "PROSSEGUIR".equals(cmd)) return;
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
                log("Movido por comando para: " + destino, TipoLog.COMANDO);
                atualizarUI();
            }
        } else if ("RESTART".equals(cmd)) {
            if (possuido) {
                if (new Random().nextDouble() > 0.20) {
                    possuido = false;
                    synchronized (this) { eventoInterno(); }
                    log("Reiniciado com sucesso!", TipoLog.COMANDO);
                } else {
                    log("Falha ao reiniciar — ainda possuido.", TipoLog.ERRO);
                }
                atualizarUI();
            }
        }
    }

    // =========================================================================
    // RELOGIOS LOGICOS
    // =========================================================================
    private synchronized void eventoInterno()  { lamport++; vetorial.merge(nome, 1, Integer::sum); }
    private synchronized void eventoEnvio()    { lamport++; vetorial.merge(nome, 1, Integer::sum); }
    private synchronized void eventoRecebimento(int lR, Map<String, Integer> vR) {
        lamport = Math.max(lamport, lR) + 1;
        vR.forEach((k, val) -> vetorial.merge(k, val, Math::max));
        vetorial.merge(nome, 1, Integer::sum);
    }

    // =========================================================================
    // MAPA
    // =========================================================================
    private static final String[] SALAS = {
            "Refeitorio","Palco","Backstage","Covo do Pirata",
            "Almoxarifado","Corredor Oeste","Escritório",
            "Corredor Leste","Cozinha","Banheiros",
            "Verificando Escritório"
    };
    private static final int[][] MAPA = {
            {1,1,1,1,0,1,0,1,0,1,0}, // 0  Refeitório
            {1,1,0,0,0,0,0,0,0,0,0}, // 1  Palco
            {1,0,1,0,0,0,0,0,0,0,0}, // 2  Backstage
            {1,0,0,1,0,0,0,0,0,0,0}, // 3  Covo do Pirata
            {0,0,0,0,1,1,0,0,0,0,0}, // 4  Almoxarifado
            {1,0,0,0,1,1,0,0,0,0,1}, // 5  Corredor Oeste
            {0,0,0,0,0,0,1,1,0,0,0}, // 6  Escritório
            {1,0,0,0,0,0,1,1,1,0,0}, // 7  Corredor Leste
            {0,0,0,0,0,0,0,1,1,0,0}, // 8  Cozinha
            {1,0,0,0,0,0,0,0,0,1,0}, // 9  Banheiros
            {0,0,0,0,0,1,1,0,0,0,1}, // 10 Verificando Escritório
    };

    public String move(String local) {
        int atual = -1;
        for (int i = 0; i < SALAS.length; i++) if (SALAS[i].equals(local)) { atual = i; break; }
        if (atual == -1) return local;
        List<Integer> viz = new ArrayList<>();
        for (int i = 0; i < SALAS.length; i++) if (MAPA[atual][i] == 1 && i != atual) viz.add(i);
        return viz.isEmpty() ? local : SALAS[viz.get(new Random().nextInt(viz.size()))];
    }

    // =========================================================================
    // UTILITARIOS
    // =========================================================================
    private static RelogioVetorial toProtoVetorial(Map<String, Integer> v) {
        return RelogioVetorial.newBuilder().putAllEntradas(v).build();
    }

    private static int portaLivre(int inicio) {
        for (int p = inicio; p < inicio + 100; p++) {
            try (ServerSocket s = new ServerSocket(p)) { return p; }
            catch (IOException ignored) {}
        }
        throw new RuntimeException("Nenhuma porta livre a partir de " + inicio);
    }

    // =========================================================================
    // MAIN
    // =========================================================================
    public static void main(String[] args) throws IOException {
        try { UIManager.setLookAndFeel(UIManager.getSystemLookAndFeelClassName()); }
        catch (Exception ignored) {}

        String nome = JOptionPane.showInputDialog(null,
                "Nome do animatronico:", "FNAF — Iniciar Animatronico", JOptionPane.PLAIN_MESSAGE);
        if (nome == null || nome.isBlank()) return;
        nome = nome.trim();

        int porta = portaLivre(9000);
        new Animatronic(nome, porta).ligar();
    }
}
