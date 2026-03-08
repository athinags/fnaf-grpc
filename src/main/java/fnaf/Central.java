package fnaf;

import fnaf.proto.*;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;

import javax.swing.*;
import javax.swing.border.*;
import javax.swing.table.*;
import java.awt.*;
import java.io.IOException;
import java.util.*;
import java.util.List;
import java.util.logging.Logger;

/**
 * Central de Controle — FNaF com gRPC.
 *
 * Mudanças em relação à versão TCP+ObjectStream:
 *   - Expõe CentralServiceGrpc (porta 8000) via Netty/gRPC.
 *   - Registra-se no Gerenciador via stub gRPC bloqueante.
 *   - Toda serialização/deserialização usa Protobuf (sem Java Serialization).
 *   - Relógios de Lamport e Vetorial mantidos e exibidos na UI (sem alteração semântica).
 *
 * Relógio de Lamport: L = max(L_local, L_remoto) + 1 em todo recebimento.
 * Relógio Vetorial:   merge componente a componente em todo recebimento.
 */
public class Central {

    private static final int PORTA_CENTRAL     = 8000;
    private static final int PORTA_GERENCIADOR = 3322;
    private static final Logger log = Logger.getLogger(Central.class.getName());

    // ---- Estado dos animatrônicos -------------------------------------------
    private static final Map<String, String>                    animatronicStatus   = new LinkedHashMap<>();
    private static final Map<String, String>                    comandosPendentes   = new HashMap<>();
    private static final Set<String>                            todosAtendidos      = new HashSet<>();
    private static final Map<String, Map<String, Integer>>      ultimoVetorPorRobo  = new LinkedHashMap<>();

    // ---- Relógios lógicos (sincronizados em Central.class) ------------------
    private static int                        lamport = 0;
    private static final Map<String, Integer> vetorial = new LinkedHashMap<>();

    // ---- Componentes de UI --------------------------------------------------
    private static JTextArea         logArea;
    private static DefaultTableModel tableModel;
    private static JLabel            lamportLabel;
    private static JLabel            vetorialLabel;
    private static JLabel            totalLabel;

    // ---- Cores --------------------------------------------------------------
    private static final Color COR_FUNDO       = new Color(20, 22, 30);
    private static final Color COR_PAINEL      = new Color(30, 33, 45);
    private static final Color COR_TABELA      = new Color(24, 26, 36);
    private static final Color COR_DESTAQUE    = new Color(100, 160, 230);
    private static final Color COR_DESTAQUE2   = new Color(230, 180, 70);
    private static final Color COR_TEXTO       = new Color(215, 218, 230);
    private static final Color COR_FRACO       = new Color(130, 135, 160);
    private static final Color COR_BORDA       = new Color(50, 55, 75);
    private static final Color COR_LOG_FUNDO   = new Color(14, 15, 22);
    private static final Color COR_POSSUIDO_BG = new Color(70, 18, 18);
    private static final Color COR_POSSUIDO_FG = new Color(240, 90, 90);

    // =========================================================================
    //  MAIN
    // =========================================================================
    public static void main(String[] args) throws IOException, InterruptedException {
        SwingUtilities.invokeLater(Central::tela);
        registrarNoGerenciador();
        iniciarServidorGrpc();
    }

    // =========================================================================
    //  REGISTRO NO GERENCIADOR (stub gRPC bloqueante)
    // =========================================================================
    public static void registrarNoGerenciador() {
        ManagedChannel canal = ManagedChannelBuilder
                .forAddress("192.168.0.5", PORTA_GERENCIADOR)
                .usePlaintext()
                .build();
        try {
            GerenciadorServiceGrpc.GerenciadorServiceBlockingStub stub =
                    GerenciadorServiceGrpc.newBlockingStub(canal);

            int l;
            Map<String, Integer> v;
            synchronized (Central.class) {
                lamport++;
                vetorial.merge("Central", 1, Integer::sum);
                l = lamport;
                v = new LinkedHashMap<>(vetorial);
            }

            RegistroRequest req = RegistroRequest.newBuilder()
                    .setNome("Central")
                    .setEndereco("192.168.0.5:" + PORTA_CENTRAL)
                    .setRelogioLamport(l)
                    .setRelogioVetorial(toProtoVetorial(v))
                    .build();

            RegistroResponse resp = stub.registrar(req);
            logUi("SISTEMA", "Central registrada no Gerenciador: " + resp.getConfirmacao(), TipoLog.INFO);

        } catch (Exception e) {
            logUi("SISTEMA", "Erro ao registrar no Gerenciador: " + e.getMessage(), TipoLog.ALERTA);
        } finally {
            canal.shutdown();
        }
    }

    // =========================================================================
    //  SERVIDOR gRPC (porta 8000)
    // =========================================================================
    public static void iniciarServidorGrpc() throws IOException, InterruptedException {
        Server server = ServerBuilder
                .forPort(PORTA_CENTRAL)
                .addService(new CentralServiceImpl())
                .build()
                .start();

        logUi("SISTEMA", "Servidor gRPC Central aguardando animatrônicos na porta " + PORTA_CENTRAL, TipoLog.INFO);

        Runtime.getRuntime().addShutdownHook(new Thread(server::shutdown));
        server.awaitTermination();
    }

    // =========================================================================
    //  Implementação gRPC do CentralService
    // =========================================================================
    static class CentralServiceImpl extends CentralServiceGrpc.CentralServiceImplBase {

        /**
         * RPC EnviarStatus — recebe o status do animatrônico e retorna um comando.
         * Substitui o método lidarComConexao() da versão TCP.
         */
        @Override
        public void enviarStatus(StatusRequest req,
                                 StreamObserver<ComandoResponse> obs) {

            String nomeRobo = req.getNome();
            String conteudo = req.getInfo();
            int    lRemoto  = req.getRelogioLamport();
            Map<String, Integer> vRemoto = req.getRelogioVetorial().getEntradasMap();

            // --- Merge dos relógios (evento de RECEBIMENTO) ------------------
            synchronized (Central.class) {
                lamport = Math.max(lamport, lRemoto) + 1;
                for (Map.Entry<String, Integer> e : vRemoto.entrySet())
                    vetorial.merge(e.getKey(), e.getValue(), Math::max);
                vetorial.merge("Central", 1, Integer::sum);
            }

            // --- Análise causal para o log -----------------------------------
            String analise = analisarCausalidade(nomeRobo, lRemoto, vRemoto);

            boolean possuido = conteudo.contains("POSSUIDO");
            logUi(nomeRobo,
                  "STATUS recebido  |  " + conteudo
                  + "  |  L_remoto=" + lRemoto + "  " + analise,
                  possuido ? TipoLog.ALERTA : TipoLog.INFO);

            // --- Atualiza estado ---------------------------------------------
            synchronized (animatronicStatus) {
                animatronicStatus.put(nomeRobo, conteudo);
            }
            synchronized (ultimoVetorPorRobo) {
                ultimoVetorPorRobo.put(nomeRobo, new LinkedHashMap<>(vRemoto));
            }
            atualizarTabela(nomeRobo, conteudo);

            // --- Determina comando a enviar ----------------------------------
            String acao = "PROSSEGUIR";
            synchronized (comandosPendentes) {
                if (comandosPendentes.containsKey(nomeRobo)) {
                    acao = comandosPendentes.remove(nomeRobo);
                } else if (comandosPendentes.containsKey("TODOS")
                        && !todosAtendidos.contains(nomeRobo)) {
                    acao = comandosPendentes.get("TODOS");
                    todosAtendidos.add(nomeRobo);
                    Set<String> robosConhecidos;
                    synchronized (animatronicStatus) {
                        robosConhecidos = new HashSet<>(animatronicStatus.keySet());
                    }
                    if (todosAtendidos.containsAll(robosConhecidos)) {
                        comandosPendentes.remove("TODOS");
                        todosAtendidos.clear();
                    }
                }
            }

            // --- Evento de ENVIO (relógio) ------------------------------------
            int lEnvio;
            Map<String, Integer> vEnvio;
            synchronized (Central.class) {
                lamport++;
                vetorial.merge("Central", 1, Integer::sum);
                lEnvio = lamport;
                vEnvio = new LinkedHashMap<>(vetorial);
            }

            // --- Resposta via gRPC -------------------------------------------
            ComandoResponse resposta = ComandoResponse.newBuilder()
                    .setComando(acao)
                    .setRelogioLamport(lEnvio)
                    .setRelogioVetorial(toProtoVetorial(vEnvio))
                    .build();

            obs.onNext(resposta);
            obs.onCompleted();

            atualizarLabels();
            if (!"PROSSEGUIR".equals(acao)) {
                logUi(nomeRobo, "COMANDO enviado: " + acao, TipoLog.COMANDO);
            }
        }
    }

    // =========================================================================
    //  ANÁLISE CAUSAL (relógios vetoriais)
    // =========================================================================
    private static String analisarCausalidade(String remetente,
            int lRemoto, Map<String, Integer> vNovo) {
        StringBuilder sb = new StringBuilder();
        synchronized (Central.class) {
            sb.append("[Lamport: ").append(lRemoto).append(" -> ").append(lamport)
              .append(" aconteceu-antes]");
        }
        Map<String, Map<String, Integer>> copia;
        synchronized (ultimoVetorPorRobo) {
            copia = new LinkedHashMap<>(ultimoVetorPorRobo);
        }
        for (Map.Entry<String, Map<String, Integer>> entry : copia.entrySet()) {
            String outro = entry.getKey();
            if (outro.equals(remetente)) continue;
            Map<String, Integer> vOutro = entry.getValue();
            if (!dominaOuIgual(vNovo, vOutro) && !dominaOuIgual(vOutro, vNovo)) {
                sb.append("  [SIMULTÂNEO com ").append(outro).append("]");
            }
        }
        return sb.toString();
    }

    private static boolean dominaOuIgual(Map<String, Integer> va, Map<String, Integer> vb) {
        for (Map.Entry<String, Integer> e : vb.entrySet())
            if (va.getOrDefault(e.getKey(), 0) < e.getValue()) return false;
        return true;
    }

    // =========================================================================
    //  AÇÕES DOS BOTÕES
    // =========================================================================
    private static void mostrarStatus() {
        logUi("SISTEMA", "=== STATUS ATUAL ===", TipoLog.INFO);
        synchronized (animatronicStatus) {
            animatronicStatus.forEach((n, s) -> logUi(n, s, TipoLog.INFO));
        }
        synchronized (Central.class) {
            logUi("SISTEMA", "Lamport=" + lamport + "  Vetorial=" + vetorial, TipoLog.INFO);
        }
    }

    private static void enviarComando() {
        List<String> lista;
        synchronized (animatronicStatus) {
            lista = new ArrayList<>(animatronicStatus.keySet());
        }
        if (lista.isEmpty()) {
            JOptionPane.showMessageDialog(null,
                    "Nenhum animatrônico conectado ainda.", "Aviso",
                    JOptionPane.WARNING_MESSAGE);
            return;
        }
        lista.add(0, "TODOS");

        String alvo = (String) JOptionPane.showInputDialog(null,
                "Selecione o alvo do comando:", "Enviar Comando",
                JOptionPane.PLAIN_MESSAGE, null, lista.toArray(), lista.get(0));
        if (alvo == null) return;

        String[] cats = {"MOVER PARA LOCAL", "CONSERTO (RESTART)"};
        String cat = (String) JOptionPane.showInputDialog(null,
                "Tipo de comando:", "Categoria",
                JOptionPane.PLAIN_MESSAGE, null, cats, cats[0]);
        if (cat == null) return;

        String cmd = "";
        if (cat.startsWith("MOVER")) {
            String[] locais = {"Palco", "Refeitório", "Cozinha", "Escritório",
                               "Almoxarifado", "Backstage", "Banheiros", "Covo do Pirata"};
            String loc = (String) JOptionPane.showInputDialog(null,
                    "Destino:", "Mover Animatrônico",
                    JOptionPane.PLAIN_MESSAGE, null, locais, locais[0]);
            if (loc != null) cmd = "GOTO:" + loc;
        } else {
            cmd = "RESTART";
        }

        if (!cmd.isEmpty()) {
            synchronized (comandosPendentes) {
                if ("TODOS".equals(alvo)) todosAtendidos.clear();
                comandosPendentes.put(alvo, cmd);
            }
            logUi("SISTEMA", "Comando agendado para " + alvo + ": " + cmd, TipoLog.COMANDO);
        }
    }

    // =========================================================================
    //  INTERFACE GRÁFICA  (inalterada em relação à versão TCP)
    // =========================================================================
    public static void tela() {
        try { UIManager.setLookAndFeel(UIManager.getSystemLookAndFeelClassName()); }
        catch (Exception ignored) {}

        JFrame frame = new JFrame("Central de Controle — FNaF [gRPC]");
        frame.setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        frame.setSize(1100, 680);
        frame.setMinimumSize(new Dimension(900, 550));
        frame.getContentPane().setBackground(COR_FUNDO);
        frame.setLayout(new BorderLayout(6, 6));

        frame.add(criarPainelRelogios(), BorderLayout.NORTH);
        frame.add(criarPainelCentral(),  BorderLayout.CENTER);
        frame.add(criarPainelBotoes(),   BorderLayout.SOUTH);

        frame.setLocationRelativeTo(null);
        frame.setVisible(true);
        logUi("SISTEMA", "Central iniciada — aguardando animatrônicos na porta " + PORTA_CENTRAL, TipoLog.INFO);
    }

    private static JPanel criarPainelRelogios() {
        JPanel p = new JPanel(new FlowLayout(FlowLayout.LEFT, 20, 8));
        p.setBackground(COR_PAINEL);
        p.setBorder(new MatteBorder(0, 0, 1, 0, COR_BORDA));

        lamportLabel  = rotuloNegrito("0", 15, COR_DESTAQUE2);
        vetorialLabel = new JLabel("{}");
        vetorialLabel.setForeground(COR_FRACO);
        vetorialLabel.setFont(new Font("Monospaced", Font.PLAIN, 13));

        p.add(rotuloNegrito("RELÓGIOS LÓGICOS", 13, COR_DESTAQUE));
        p.add(separador());
        p.add(rotuloNegrito("Lamport:", 13, COR_FRACO));
        p.add(lamportLabel);
        p.add(separador());
        p.add(rotuloNegrito("Vetorial:", 13, COR_FRACO));
        p.add(vetorialLabel);
        return p;
    }

    private static JSplitPane criarPainelCentral() {
        JSplitPane split = new JSplitPane(JSplitPane.HORIZONTAL_SPLIT,
                criarPainelTabela(), criarPainelLog());
        split.setResizeWeight(0.32);
        split.setDividerSize(5);
        split.setBackground(COR_FUNDO);
        return split;
    }

    private static JPanel criarPainelTabela() {
        String[] cols = {"Animatrônico", "Status"};
        tableModel = new DefaultTableModel(cols, 0) {
            public boolean isCellEditable(int r, int c) { return false; }
        };

        JTable tabela = new JTable(tableModel);
        tabela.setBackground(COR_TABELA);
        tabela.setForeground(COR_TEXTO);
        tabela.setGridColor(COR_BORDA);
        tabela.setRowHeight(30);
        tabela.setFont(new Font("Segoe UI", Font.PLAIN, 13));
        tabela.getTableHeader().setBackground(COR_PAINEL);
        tabela.getTableHeader().setForeground(COR_DESTAQUE);
        tabela.getTableHeader().setFont(new Font("Segoe UI", Font.BOLD, 13));
        tabela.setSelectionBackground(new Color(55, 85, 140));
        tabela.setDefaultRenderer(Object.class, new DefaultTableCellRenderer() {
            @Override
            public Component getTableCellRendererComponent(JTable t, Object v,
                    boolean sel, boolean foc, int row, int col) {
                super.getTableCellRendererComponent(t, v, sel, foc, row, col);
                String st = (String) t.getModel().getValueAt(row, 1);
                boolean possuido = st != null && st.contains("POSSUIDO");
                setBackground(sel ? new Color(55, 85, 140) : possuido ? COR_POSSUIDO_BG : COR_TABELA);
                setForeground(possuido ? COR_POSSUIDO_FG : COR_TEXTO);
                setBorder(new EmptyBorder(3, 10, 3, 10));
                return this;
            }
        });

        JScrollPane scroll = new JScrollPane(tabela);
        scroll.setBorder(new LineBorder(COR_BORDA));
        scroll.getViewport().setBackground(COR_TABELA);

        totalLabel = new JLabel("Conectados: 0");
        totalLabel.setForeground(COR_FRACO);
        totalLabel.setFont(new Font("Segoe UI", Font.PLAIN, 12));
        totalLabel.setBorder(new EmptyBorder(4, 2, 2, 2));

        JPanel p = new JPanel(new BorderLayout(4, 4));
        p.setBackground(COR_FUNDO);
        p.setBorder(new EmptyBorder(8, 8, 8, 4));
        p.add(rotuloNegrito("STATUS DOS ANIMATRÔNICOS", 13, COR_DESTAQUE), BorderLayout.NORTH);
        p.add(scroll,     BorderLayout.CENTER);
        p.add(totalLabel, BorderLayout.SOUTH);
        return p;
    }

    private static JPanel criarPainelLog() {
        logArea = new JTextArea();
        logArea.setEditable(false);
        logArea.setBackground(COR_LOG_FUNDO);
        logArea.setForeground(new Color(190, 210, 190));
        logArea.setFont(new Font("Monospaced", Font.PLAIN, 13));
        logArea.setLineWrap(true);
        logArea.setWrapStyleWord(true);
        logArea.setBorder(new EmptyBorder(6, 8, 6, 8));

        JScrollPane scroll = new JScrollPane(logArea);
        scroll.setBorder(new LineBorder(COR_BORDA));

        JPanel cab = new JPanel(new BorderLayout());
        cab.setBackground(COR_FUNDO);
        cab.add(rotuloNegrito("LOG DE EVENTOS", 13, COR_DESTAQUE), BorderLayout.WEST);

        JPanel p = new JPanel(new BorderLayout(4, 6));
        p.setBackground(COR_FUNDO);
        p.setBorder(new EmptyBorder(8, 4, 8, 8));
        p.add(cab,    BorderLayout.NORTH);
        p.add(scroll, BorderLayout.CENTER);
        return p;
    }

    private static JPanel criarPainelBotoes() {
        JPanel p = new JPanel(new FlowLayout(FlowLayout.CENTER, 14, 8));
        p.setBackground(COR_PAINEL);
        p.setBorder(new MatteBorder(1, 0, 0, 0, COR_BORDA));

        JButton btnStatus  = botao("Ver Status",      COR_FUNDO);
        JButton btnComando = botao("Enviar Comando",   COR_FUNDO);
        JButton btnLimpar  = botao("Limpar Log",       COR_FUNDO);

        btnStatus .addActionListener(e -> mostrarStatus());
        btnComando.addActionListener(e -> enviarComando());
        btnLimpar .addActionListener(e -> logArea.setText(""));

        p.add(btnStatus);
        p.add(btnComando);
        p.add(btnLimpar);
        return p;
    }

    // =========================================================================
    //  LOG ESTRUTURADO
    // =========================================================================
    public enum TipoLog { INFO, ALERTA, COMANDO }

    public static void logUi(String origem, String msg, TipoLog tipo) {
        int l;
        Map<String, Integer> v;
        synchronized (Central.class) {
            l = lamport;
            v = new LinkedHashMap<>(vetorial);
        }
        String linha =
            "L=" + l + "  V=" + v + "\n" +
            "[" + tipo.name() + "]  " + origem + "  ->  " + msg + "\n" +
            "------------------------------------------------------------------------\n";

        SwingUtilities.invokeLater(() -> {
            logArea.append(linha);
            logArea.setCaretPosition(logArea.getDocument().getLength());
        });
        atualizarLabels();
    }

    // =========================================================================
    //  AUXILIARES DE UI
    // =========================================================================
    private static void atualizarTabela(String nome, String status) {
        SwingUtilities.invokeLater(() -> {
            for (int i = 0; i < tableModel.getRowCount(); i++) {
                if (nome.equals(tableModel.getValueAt(i, 0))) {
                    tableModel.setValueAt(status, i, 1);
                    return;
                }
            }
            tableModel.addRow(new Object[]{nome, status});
            totalLabel.setText("Conectados: " + tableModel.getRowCount());
        });
    }

    private static void atualizarLabels() {
        SwingUtilities.invokeLater(() -> {
            synchronized (Central.class) {
                lamportLabel .setText(String.valueOf(lamport));
                vetorialLabel.setText(vetorial.toString());
            }
        });
    }

    private static JLabel rotuloNegrito(String text, int size, Color color) {
        JLabel l = new JLabel(text);
        l.setForeground(color);
        l.setFont(new Font("Segoe UI", Font.BOLD, size));
        return l;
    }

    private static JSeparator separador() {
        JSeparator s = new JSeparator(JSeparator.VERTICAL);
        s.setPreferredSize(new Dimension(1, 22));
        s.setForeground(COR_BORDA);
        return s;
    }

    private static JButton botao(String text, Color bg) {
        JButton b = new JButton(text);
        b.setBackground(bg);
        b.setForeground(COR_DESTAQUE);
        b.setFont(new Font("Segoe UI", Font.BOLD, 13));
        b.setFocusPainted(false);
        b.setCursor(new Cursor(Cursor.HAND_CURSOR));
        b.setPreferredSize(new Dimension(175, 36));
        return b;
    }

    // =========================================================================
    //  UTILITÁRIO PROTO
    // =========================================================================
    static RelogioVetorial toProtoVetorial(Map<String, Integer> v) {
        return RelogioVetorial.newBuilder().putAllEntradas(v).build();
    }
}
