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
 */
public class GerenciamentodeRecursos {

    private static final int PORTA = 3322;
    private static final Logger log = Logger.getLogger(GerenciamentodeRecursos.class.getName());

    /** Mapa nome → "host:porta" dos serviços registrados */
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
         * RPC REGISTRO — animatrônico ou Central informa seu endereço.
         * Equivalente ao bloco "if (msg.getTipo() == REGISTRO)" da versão TCP.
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
         * RPC LOOKUP — animatrônico pede o endereço da Central.
         * Equivalente ao bloco "LOOKUP" da versão TCP.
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
    }
}
