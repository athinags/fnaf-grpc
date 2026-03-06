package fnaf.proto;

import static io.grpc.MethodDescriptor.generateFullMethodName;

/**
 */
@javax.annotation.Generated(
    value = "by gRPC proto compiler (version 1.63.0)",
    comments = "Source: fnaf.proto")
@io.grpc.stub.annotations.GrpcGenerated
public final class CentralServiceGrpc {

  private CentralServiceGrpc() {}

  public static final java.lang.String SERVICE_NAME = "fnaf.CentralService";

  // Static method descriptors that strictly reflect the proto.
  private static volatile io.grpc.MethodDescriptor<fnaf.proto.StatusRequest,
      fnaf.proto.ComandoResponse> getEnviarStatusMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "EnviarStatus",
      requestType = fnaf.proto.StatusRequest.class,
      responseType = fnaf.proto.ComandoResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<fnaf.proto.StatusRequest,
      fnaf.proto.ComandoResponse> getEnviarStatusMethod() {
    io.grpc.MethodDescriptor<fnaf.proto.StatusRequest, fnaf.proto.ComandoResponse> getEnviarStatusMethod;
    if ((getEnviarStatusMethod = CentralServiceGrpc.getEnviarStatusMethod) == null) {
      synchronized (CentralServiceGrpc.class) {
        if ((getEnviarStatusMethod = CentralServiceGrpc.getEnviarStatusMethod) == null) {
          CentralServiceGrpc.getEnviarStatusMethod = getEnviarStatusMethod =
              io.grpc.MethodDescriptor.<fnaf.proto.StatusRequest, fnaf.proto.ComandoResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "EnviarStatus"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  fnaf.proto.StatusRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  fnaf.proto.ComandoResponse.getDefaultInstance()))
              .setSchemaDescriptor(new CentralServiceMethodDescriptorSupplier("EnviarStatus"))
              .build();
        }
      }
    }
    return getEnviarStatusMethod;
  }

  /**
   * Creates a new async stub that supports all call types for the service
   */
  public static CentralServiceStub newStub(io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<CentralServiceStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<CentralServiceStub>() {
        @java.lang.Override
        public CentralServiceStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new CentralServiceStub(channel, callOptions);
        }
      };
    return CentralServiceStub.newStub(factory, channel);
  }

  /**
   * Creates a new blocking-style stub that supports unary and streaming output calls on the service
   */
  public static CentralServiceBlockingStub newBlockingStub(
      io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<CentralServiceBlockingStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<CentralServiceBlockingStub>() {
        @java.lang.Override
        public CentralServiceBlockingStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new CentralServiceBlockingStub(channel, callOptions);
        }
      };
    return CentralServiceBlockingStub.newStub(factory, channel);
  }

  /**
   * Creates a new ListenableFuture-style stub that supports unary calls on the service
   */
  public static CentralServiceFutureStub newFutureStub(
      io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<CentralServiceFutureStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<CentralServiceFutureStub>() {
        @java.lang.Override
        public CentralServiceFutureStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new CentralServiceFutureStub(channel, callOptions);
        }
      };
    return CentralServiceFutureStub.newStub(factory, channel);
  }

  /**
   */
  public interface AsyncService {

    /**
     */
    default void enviarStatus(fnaf.proto.StatusRequest request,
        io.grpc.stub.StreamObserver<fnaf.proto.ComandoResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getEnviarStatusMethod(), responseObserver);
    }
  }

  /**
   * Base class for the server implementation of the service CentralService.
   */
  public static abstract class CentralServiceImplBase
      implements io.grpc.BindableService, AsyncService {

    @java.lang.Override public final io.grpc.ServerServiceDefinition bindService() {
      return CentralServiceGrpc.bindService(this);
    }
  }

  /**
   * A stub to allow clients to do asynchronous rpc calls to service CentralService.
   */
  public static final class CentralServiceStub
      extends io.grpc.stub.AbstractAsyncStub<CentralServiceStub> {
    private CentralServiceStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected CentralServiceStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new CentralServiceStub(channel, callOptions);
    }

    /**
     */
    public void enviarStatus(fnaf.proto.StatusRequest request,
        io.grpc.stub.StreamObserver<fnaf.proto.ComandoResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getEnviarStatusMethod(), getCallOptions()), request, responseObserver);
    }
  }

  /**
   * A stub to allow clients to do synchronous rpc calls to service CentralService.
   */
  public static final class CentralServiceBlockingStub
      extends io.grpc.stub.AbstractBlockingStub<CentralServiceBlockingStub> {
    private CentralServiceBlockingStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected CentralServiceBlockingStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new CentralServiceBlockingStub(channel, callOptions);
    }

    /**
     */
    public fnaf.proto.ComandoResponse enviarStatus(fnaf.proto.StatusRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getEnviarStatusMethod(), getCallOptions(), request);
    }
  }

  /**
   * A stub to allow clients to do ListenableFuture-style rpc calls to service CentralService.
   */
  public static final class CentralServiceFutureStub
      extends io.grpc.stub.AbstractFutureStub<CentralServiceFutureStub> {
    private CentralServiceFutureStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected CentralServiceFutureStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new CentralServiceFutureStub(channel, callOptions);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<fnaf.proto.ComandoResponse> enviarStatus(
        fnaf.proto.StatusRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getEnviarStatusMethod(), getCallOptions()), request);
    }
  }

  private static final int METHODID_ENVIAR_STATUS = 0;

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
        case METHODID_ENVIAR_STATUS:
          serviceImpl.enviarStatus((fnaf.proto.StatusRequest) request,
              (io.grpc.stub.StreamObserver<fnaf.proto.ComandoResponse>) responseObserver);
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
          getEnviarStatusMethod(),
          io.grpc.stub.ServerCalls.asyncUnaryCall(
            new MethodHandlers<
              fnaf.proto.StatusRequest,
              fnaf.proto.ComandoResponse>(
                service, METHODID_ENVIAR_STATUS)))
        .build();
  }

  private static abstract class CentralServiceBaseDescriptorSupplier
      implements io.grpc.protobuf.ProtoFileDescriptorSupplier, io.grpc.protobuf.ProtoServiceDescriptorSupplier {
    CentralServiceBaseDescriptorSupplier() {}

    @java.lang.Override
    public com.google.protobuf.Descriptors.FileDescriptor getFileDescriptor() {
      return fnaf.proto.FnafProto.getDescriptor();
    }

    @java.lang.Override
    public com.google.protobuf.Descriptors.ServiceDescriptor getServiceDescriptor() {
      return getFileDescriptor().findServiceByName("CentralService");
    }
  }

  private static final class CentralServiceFileDescriptorSupplier
      extends CentralServiceBaseDescriptorSupplier {
    CentralServiceFileDescriptorSupplier() {}
  }

  private static final class CentralServiceMethodDescriptorSupplier
      extends CentralServiceBaseDescriptorSupplier
      implements io.grpc.protobuf.ProtoMethodDescriptorSupplier {
    private final java.lang.String methodName;

    CentralServiceMethodDescriptorSupplier(java.lang.String methodName) {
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
      synchronized (CentralServiceGrpc.class) {
        result = serviceDescriptor;
        if (result == null) {
          serviceDescriptor = result = io.grpc.ServiceDescriptor.newBuilder(SERVICE_NAME)
              .setSchemaDescriptor(new CentralServiceFileDescriptorSupplier())
              .addMethod(getEnviarStatusMethod())
              .build();
        }
      }
    }
    return result;
  }
}
