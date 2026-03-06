package fnaf;

import fnaf.proto.*;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.logging.Logger;

/**
 * Gerenciador de Recursos — Serviço de Nomes via gRPC.
 *
 * Porta gRPC: 3322 (exclusiva para REGISTRO e LOOKUP).
 *
 * Diferenças em relação à versão TCP+ObjectStream:
 *   - Comunicação via HTTP/2 + Protobuf (gRPC) no lugar de TCP+Java Serialization.
 *   - Sem deadlock de OOS/OIS: o contrato de serviço é declarado no .proto.
 *   - Thread-safety gerenciada pelo executor do Netty (sem synchronized manual no servidor).
 *   - Relógios de Lamport e Vetorial ainda são registrados no log para rastreabilidade.
 *   - Novo RPC ListarAnimatronicos: permite que novos animatrônicos descubram peers
 *     automaticamente, sem configuração manual de índices ou endereços.
 */
public class GerenciamentodeRecursos {

    private static final int PORTA = 3322;
    private static final Logger log = Logger.getLogger(GerenciamentodeRecursos.class.getName());

    /** Mapa nome → "host:porta" de TODOS os serviços registrados (Central + animatrônicos) */
    private static final Map<String, String> servicos = new HashMap<>();

    public static void main(String[] args) throws IOException, InterruptedException {
        Server server = ServerBuilder
                .forPort(PORTA)
                .addService(new GerenciadorServiceImpl())
                .build()
                .start();

        log.info("=== Gerenciador de Recursos gRPC iniciado na porta " + PORTA + " ===");

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.warning("Encerrando Gerenciador...");
            server.shutdown();
        }));

        server.awaitTermination();
    }

    // =========================================================================
    //  Implementação gRPC do GerenciadorService
    // =========================================================================
    static class GerenciadorServiceImpl extends GerenciadorServiceGrpc.GerenciadorServiceImplBase {

        /**
         * RPC REGISTRO — animatrônico ou Central informa seu nome e endereço.
         */
        @Override
        public void registrar(RegistroRequest req,
                              StreamObserver<RegistroResponse> obs) {
            synchronized (servicos) {
                servicos.put(req.getNome(), req.getEndereco());
            }
            log.info("[Gerenciador] Registrado: "
                    + req.getNome() + " → " + req.getEndereco()
                    + " | Lamport=" + req.getRelogioLamport()
                    + " | Vetorial=" + req.getRelogioVetorial().getEntradasMap());

            obs.onNext(RegistroResponse.newBuilder().setConfirmacao("OK").build());
            obs.onCompleted();
        }

        /**
         * RPC LOOKUP — busca o endereço da Central pelo nome "Central".
         */
        @Override
        public void lookup(LookupRequest req,
                           StreamObserver<LookupResponse> obs) {
            String endereco;
            synchronized (servicos) {
                endereco = servicos.getOrDefault("Central", "");
            }
            log.info("[Gerenciador] LOOKUP de " + req.getRemetente()
                    + " → " + (endereco.isEmpty() ? "(não encontrado)" : endereco));

            obs.onNext(LookupResponse.newBuilder().setEndereco(endereco).build());
            obs.onCompleted();
        }

        /**
         * RPC LISTAR_ANIMATRONICOS — retorna todos os animatrônicos registrados.
         * Usado pelo Animatronic.java para descoberta automática de peers,
         * eliminando a necessidade de configuração manual de índices/endereços.
         */
        @Override
        public void listarAnimatronicos(ListarAnimatronicosRequest req,
                                        StreamObserver<ListarAnimatronicosResponse> obs) {
            ListarAnimatronicosResponse.Builder builder = ListarAnimatronicosResponse.newBuilder();
            synchronized (servicos) {
                servicos.forEach((nome, endereco) -> {
                    // Exclui a Central — só interessa aos animatrônicos os peers P2P
                    if (!"Central".equals(nome)) {
                        builder.addLista(
                                AnimatronicInfo.newBuilder()
                                        .setNome(nome)
                                        .setEndereco(endereco)
                                        .build());
                    }
                });
            }
            log.info("[Gerenciador] ListarAnimatronicos → " + builder.getListaCount() + " peers");
            obs.onNext(builder.build());
            obs.onCompleted();
        }
    }
}