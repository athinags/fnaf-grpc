package fnaf.proto;

import static io.grpc.MethodDescriptor.generateFullMethodName;

/**
 */
@javax.annotation.Generated(
    value = "by gRPC proto compiler (version 1.63.0)",
    comments = "Source: fnaf.proto")
@io.grpc.stub.annotations.GrpcGenerated
public final class GerenciadorServiceGrpc {

  private GerenciadorServiceGrpc() {}

  public static final java.lang.String SERVICE_NAME = "fnaf.GerenciadorService";

  // Static method descriptors that strictly reflect the proto.
  private static volatile io.grpc.MethodDescriptor<fnaf.proto.RegistroRequest,
      fnaf.proto.RegistroResponse> getRegistrarMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "Registrar",
      requestType = fnaf.proto.RegistroRequest.class,
      responseType = fnaf.proto.RegistroResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<fnaf.proto.RegistroRequest,
      fnaf.proto.RegistroResponse> getRegistrarMethod() {
    io.grpc.MethodDescriptor<fnaf.proto.RegistroRequest, fnaf.proto.RegistroResponse> getRegistrarMethod;
    if ((getRegistrarMethod = GerenciadorServiceGrpc.getRegistrarMethod) == null) {
      synchronized (GerenciadorServiceGrpc.class) {
        if ((getRegistrarMethod = GerenciadorServiceGrpc.getRegistrarMethod) == null) {
          GerenciadorServiceGrpc.getRegistrarMethod = getRegistrarMethod =
              io.grpc.MethodDescriptor.<fnaf.proto.RegistroRequest, fnaf.proto.RegistroResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "Registrar"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  fnaf.proto.RegistroRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  fnaf.proto.RegistroResponse.getDefaultInstance()))
              .setSchemaDescriptor(new GerenciadorServiceMethodDescriptorSupplier("Registrar"))
              .build();
        }
      }
    }
    return getRegistrarMethod;
  }

  private static volatile io.grpc.MethodDescriptor<fnaf.proto.LookupRequest,
      fnaf.proto.LookupResponse> getLookupMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "Lookup",
      requestType = fnaf.proto.LookupRequest.class,
      responseType = fnaf.proto.LookupResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<fnaf.proto.LookupRequest,
      fnaf.proto.LookupResponse> getLookupMethod() {
    io.grpc.MethodDescriptor<fnaf.proto.LookupRequest, fnaf.proto.LookupResponse> getLookupMethod;
    if ((getLookupMethod = GerenciadorServiceGrpc.getLookupMethod) == null) {
      synchronized (GerenciadorServiceGrpc.class) {
        if ((getLookupMethod = GerenciadorServiceGrpc.getLookupMethod) == null) {
          GerenciadorServiceGrpc.getLookupMethod = getLookupMethod =
              io.grpc.MethodDescriptor.<fnaf.proto.LookupRequest, fnaf.proto.LookupResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "Lookup"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  fnaf.proto.LookupRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  fnaf.proto.LookupResponse.getDefaultInstance()))
              .setSchemaDescriptor(new GerenciadorServiceMethodDescriptorSupplier("Lookup"))
              .build();
        }
      }
    }
    return getLookupMethod;
  }

  private static volatile io.grpc.MethodDescriptor<fnaf.proto.ListarAnimatronicosRequest,
      fnaf.proto.ListarAnimatronicosResponse> getListarAnimatronicosMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ListarAnimatronicos",
      requestType = fnaf.proto.ListarAnimatronicosRequest.class,
      responseType = fnaf.proto.ListarAnimatronicosResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<fnaf.proto.ListarAnimatronicosRequest,
      fnaf.proto.ListarAnimatronicosResponse> getListarAnimatronicosMethod() {
    io.grpc.MethodDescriptor<fnaf.proto.ListarAnimatronicosRequest, fnaf.proto.ListarAnimatronicosResponse> getListarAnimatronicosMethod;
    if ((getListarAnimatronicosMethod = GerenciadorServiceGrpc.getListarAnimatronicosMethod) == null) {
      synchronized (GerenciadorServiceGrpc.class) {
        if ((getListarAnimatronicosMethod = GerenciadorServiceGrpc.getListarAnimatronicosMethod) == null) {
          GerenciadorServiceGrpc.getListarAnimatronicosMethod = getListarAnimatronicosMethod =
              io.grpc.MethodDescriptor.<fnaf.proto.ListarAnimatronicosRequest, fnaf.proto.ListarAnimatronicosResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ListarAnimatronicos"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  fnaf.proto.ListarAnimatronicosRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  fnaf.proto.ListarAnimatronicosResponse.getDefaultInstance()))
              .setSchemaDescriptor(new GerenciadorServiceMethodDescriptorSupplier("ListarAnimatronicos"))
              .build();
        }
      }
    }
    return getListarAnimatronicosMethod;
  }

  /**
   * Creates a new async stub that supports all call types for the service
   */
  public static GerenciadorServiceStub newStub(io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<GerenciadorServiceStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<GerenciadorServiceStub>() {
        @java.lang.Override
        public GerenciadorServiceStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new GerenciadorServiceStub(channel, callOptions);
        }
      };
    return GerenciadorServiceStub.newStub(factory, channel);
  }

  /**
   * Creates a new blocking-style stub that supports unary and streaming output calls on the service
   */
  public static GerenciadorServiceBlockingStub newBlockingStub(
      io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<GerenciadorServiceBlockingStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<GerenciadorServiceBlockingStub>() {
        @java.lang.Override
        public GerenciadorServiceBlockingStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new GerenciadorServiceBlockingStub(channel, callOptions);
        }
      };
    return GerenciadorServiceBlockingStub.newStub(factory, channel);
  }

  /**
   * Creates a new ListenableFuture-style stub that supports unary calls on the service
   */
  public static GerenciadorServiceFutureStub newFutureStub(
      io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<GerenciadorServiceFutureStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<GerenciadorServiceFutureStub>() {
        @java.lang.Override
        public GerenciadorServiceFutureStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new GerenciadorServiceFutureStub(channel, callOptions);
        }
      };
    return GerenciadorServiceFutureStub.newStub(factory, channel);
  }

  /**
   */
  public interface AsyncService {

    /**
     */
    default void registrar(fnaf.proto.RegistroRequest request,
        io.grpc.stub.StreamObserver<fnaf.proto.RegistroResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getRegistrarMethod(), responseObserver);
    }

    /**
     */
    default void lookup(fnaf.proto.LookupRequest request,
        io.grpc.stub.StreamObserver<fnaf.proto.LookupResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getLookupMethod(), responseObserver);
    }

    /**
     */
    default void listarAnimatronicos(fnaf.proto.ListarAnimatronicosRequest request,
        io.grpc.stub.StreamObserver<fnaf.proto.ListarAnimatronicosResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getListarAnimatronicosMethod(), responseObserver);
    }
  }

  /**
   * Base class for the server implementation of the service GerenciadorService.
   */
  public static abstract class GerenciadorServiceImplBase
      implements io.grpc.BindableService, AsyncService {

    @java.lang.Override public final io.grpc.ServerServiceDefinition bindService() {
      return GerenciadorServiceGrpc.bindService(this);
    }
  }

  /**
   * A stub to allow clients to do asynchronous rpc calls to service GerenciadorService.
   */
  public static final class GerenciadorServiceStub
      extends io.grpc.stub.AbstractAsyncStub<GerenciadorServiceStub> {
    private GerenciadorServiceStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected GerenciadorServiceStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new GerenciadorServiceStub(channel, callOptions);
    }

    /**
     */
    public void registrar(fnaf.proto.RegistroRequest request,
        io.grpc.stub.StreamObserver<fnaf.proto.RegistroResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getRegistrarMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void lookup(fnaf.proto.LookupRequest request,
        io.grpc.stub.StreamObserver<fnaf.proto.LookupResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getLookupMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void listarAnimatronicos(fnaf.proto.ListarAnimatronicosRequest request,
        io.grpc.stub.StreamObserver<fnaf.proto.ListarAnimatronicosResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getListarAnimatronicosMethod(), getCallOptions()), request, responseObserver);
    }
  }

  /**
   * A stub to allow clients to do synchronous rpc calls to service GerenciadorService.
   */
  public static final class GerenciadorServiceBlockingStub
      extends io.grpc.stub.AbstractBlockingStub<GerenciadorServiceBlockingStub> {
    private GerenciadorServiceBlockingStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected GerenciadorServiceBlockingStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new GerenciadorServiceBlockingStub(channel, callOptions);
    }

    /**
     */
    public fnaf.proto.RegistroResponse registrar(fnaf.proto.RegistroRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getRegistrarMethod(), getCallOptions(), request);
    }

    /**
     */
    public fnaf.proto.LookupResponse lookup(fnaf.proto.LookupRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getLookupMethod(), getCallOptions(), request);
    }

    /**
     */
    public fnaf.proto.ListarAnimatronicosResponse listarAnimatronicos(fnaf.proto.ListarAnimatronicosRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getListarAnimatronicosMethod(), getCallOptions(), request);
    }
  }

  /**
   * A stub to allow clients to do ListenableFuture-style rpc calls to service GerenciadorService.
   */
  public static final class GerenciadorServiceFutureStub
      extends io.grpc.stub.AbstractFutureStub<GerenciadorServiceFutureStub> {
    private GerenciadorServiceFutureStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected GerenciadorServiceFutureStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new GerenciadorServiceFutureStub(channel, callOptions);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<fnaf.proto.RegistroResponse> registrar(
        fnaf.proto.RegistroRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getRegistrarMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<fnaf.proto.LookupResponse> lookup(
        fnaf.proto.LookupRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getLookupMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<fnaf.proto.ListarAnimatronicosResponse> listarAnimatronicos(
        fnaf.proto.ListarAnimatronicosRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getListarAnimatronicosMethod(), getCallOptions()), request);
    }
  }

  private static final int METHODID_REGISTRAR = 0;
  private static final int METHODID_LOOKUP = 1;
  private static final int METHODID_LISTAR_ANIMATRONICOS = 2;

  private static final class MethodHandlers<Req, Resp> implements
      io.grpc.stub.ServerCalls.UnaryMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.ServerStreamingMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.ClientStreamingMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.BidiStreamingMethod<Req, Resp> {
    private final AsyncService serviceImpl;
    private final int methodId;

    MethodHandlers(AsyncService serviceImpl, int methodId) {
      this.serviceImpl = serviceImpl;
      this.methodId = methodId;
    }

    @java.lang.Override
    @java.lang.SuppressWarnings("unchecked")
    public void invoke(Req request, io.grpc.stub.StreamObserver<Resp> responseObserver) {
      switch (methodId) {
        case METHODID_REGISTRAR:
          serviceImpl.registrar((fnaf.proto.RegistroRequest) request,
              (io.grpc.stub.StreamObserver<fnaf.proto.RegistroResponse>) responseObserver);
          break;
        case METHODID_LOOKUP:
          serviceImpl.lookup((fnaf.proto.LookupRequest) request,
              (io.grpc.stub.StreamObserver<fnaf.proto.LookupResponse>) responseObserver);
          break;
        case METHODID_LISTAR_ANIMATRONICOS:
          serviceImpl.listarAnimatronicos((fnaf.proto.ListarAnimatronicosRequest) request,
              (io.grpc.stub.StreamObserver<fnaf.proto.ListarAnimatronicosResponse>) responseObserver);
          break;
        default:
          throw new AssertionError();
      }
    }

    @java.lang.Override
    @java.lang.SuppressWarnings("unchecked")
    public io.grpc.stub.StreamObserver<Req> invoke(
        io.grpc.stub.StreamObserver<Resp> responseObserver) {
      switch (methodId) {
        default:
          throw new AssertionError();
      }
    }
  }

  public static final io.grpc.ServerServiceDefinition bindService(AsyncService service) {
    return io.grpc.ServerServiceDefinition.builder(getServiceDescriptor())
        .addMethod(
          getRegistrarMethod(),
          io.grpc.stub.ServerCalls.asyncUnaryCall(
            new MethodHandlers<
              fnaf.proto.RegistroRequest,
              fnaf.proto.RegistroResponse>(
                service, METHODID_REGISTRAR)))
        .addMethod(
          getLookupMethod(),
          io.grpc.stub.ServerCalls.asyncUnaryCall(
            new MethodHandlers<
              fnaf.proto.LookupRequest,
              fnaf.proto.LookupResponse>(
                service, METHODID_LOOKUP)))
        .addMethod(
          getListarAnimatronicosMethod(),
          io.grpc.stub.ServerCalls.asyncUnaryCall(
            new MethodHandlers<
              fnaf.proto.ListarAnimatronicosRequest,
              fnaf.proto.ListarAnimatronicosResponse>(
                service, METHODID_LISTAR_ANIMATRONICOS)))
        .build();
  }

  private static abstract class GerenciadorServiceBaseDescriptorSupplier
      implements io.grpc.protobuf.ProtoFileDescriptorSupplier, io.grpc.protobuf.ProtoServiceDescriptorSupplier {
    GerenciadorServiceBaseDescriptorSupplier() {}

    @java.lang.Override
    public com.google.protobuf.Descriptors.FileDescriptor getFileDescriptor() {
      return fnaf.proto.FnafProto.getDescriptor();
    }

    @java.lang.Override
    public com.google.protobuf.Descriptors.ServiceDescriptor getServiceDescriptor() {
      return getFileDescriptor().findServiceByName("GerenciadorService");
    }
  }

  private static final class GerenciadorServiceFileDescriptorSupplier
      extends GerenciadorServiceBaseDescriptorSupplier {
    GerenciadorServiceFileDescriptorSupplier() {}
  }

  private static final class GerenciadorServiceMethodDescriptorSupplier
      extends GerenciadorServiceBaseDescriptorSupplier
      implements io.grpc.protobuf.ProtoMethodDescriptorSupplier {
    private final java.lang.String methodName;

    GerenciadorServiceMethodDescriptorSupplier(java.lang.String methodName) {
      this.methodName = methodName;
    }

    @java.lang.Override
    public com.google.protobuf.Descriptors.MethodDescriptor getMethodDescriptor() {
      return getServiceDescriptor().findMethodByName(methodName);
    }
  }

  private static volatile io.grpc.ServiceDescriptor serviceDescriptor;

  public static io.grpc.ServiceDescriptor getServiceDescriptor() {
    io.grpc.ServiceDescriptor result = serviceDescriptor;
    if (result == null) {
      synchronized (GerenciadorServiceGrpc.class) {
        result = serviceDescriptor;
        if (result == null) {
          serviceDescriptor = result = io.grpc.ServiceDescriptor.newBuilder(SERVICE_NAME)
              .setSchemaDescriptor(new GerenciadorServiceFileDescriptorSupplier())
              .addMethod(getRegistrarMethod())
              .addMethod(getLookupMethod())
              .addMethod(getListarAnimatronicosMethod())
              .build();
        }
      }
    }
    return result;
  }
}
