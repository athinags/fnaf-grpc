package fnaf.proto;

import static io.grpc.MethodDescriptor.generateFullMethodName;

/**
 */
@javax.annotation.Generated(
    value = "by gRPC proto compiler (version 1.63.0)",
    comments = "Source: fnaf.proto")
@io.grpc.stub.annotations.GrpcGenerated
public final class AnimatronicServiceGrpc {

  private AnimatronicServiceGrpc() {}

  public static final java.lang.String SERVICE_NAME = "fnaf.AnimatronicService";

  // Static method descriptors that strictly reflect the proto.
  private static volatile io.grpc.MethodDescriptor<fnaf.proto.MutexRequest,
      fnaf.proto.MutexResponse> getSolicitarMutexMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "SolicitarMutex",
      requestType = fnaf.proto.MutexRequest.class,
      responseType = fnaf.proto.MutexResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<fnaf.proto.MutexRequest,
      fnaf.proto.MutexResponse> getSolicitarMutexMethod() {
    io.grpc.MethodDescriptor<fnaf.proto.MutexRequest, fnaf.proto.MutexResponse> getSolicitarMutexMethod;
    if ((getSolicitarMutexMethod = AnimatronicServiceGrpc.getSolicitarMutexMethod) == null) {
      synchronized (AnimatronicServiceGrpc.class) {
        if ((getSolicitarMutexMethod = AnimatronicServiceGrpc.getSolicitarMutexMethod) == null) {
          AnimatronicServiceGrpc.getSolicitarMutexMethod = getSolicitarMutexMethod =
              io.grpc.MethodDescriptor.<fnaf.proto.MutexRequest, fnaf.proto.MutexResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "SolicitarMutex"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  fnaf.proto.MutexRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  fnaf.proto.MutexResponse.getDefaultInstance()))
              .setSchemaDescriptor(new AnimatronicServiceMethodDescriptorSupplier("SolicitarMutex"))
              .build();
        }
      }
    }
    return getSolicitarMutexMethod;
  }

  /**
   * Creates a new async stub that supports all call types for the service
   */
  public static AnimatronicServiceStub newStub(io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<AnimatronicServiceStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<AnimatronicServiceStub>() {
        @java.lang.Override
        public AnimatronicServiceStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new AnimatronicServiceStub(channel, callOptions);
        }
      };
    return AnimatronicServiceStub.newStub(factory, channel);
  }

  /**
   * Creates a new blocking-style stub that supports unary and streaming output calls on the service
   */
  public static AnimatronicServiceBlockingStub newBlockingStub(
      io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<AnimatronicServiceBlockingStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<AnimatronicServiceBlockingStub>() {
        @java.lang.Override
        public AnimatronicServiceBlockingStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new AnimatronicServiceBlockingStub(channel, callOptions);
        }
      };
    return AnimatronicServiceBlockingStub.newStub(factory, channel);
  }

  /**
   * Creates a new ListenableFuture-style stub that supports unary calls on the service
   */
  public static AnimatronicServiceFutureStub newFutureStub(
      io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<AnimatronicServiceFutureStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<AnimatronicServiceFutureStub>() {
        @java.lang.Override
        public AnimatronicServiceFutureStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new AnimatronicServiceFutureStub(channel, callOptions);
        }
      };
    return AnimatronicServiceFutureStub.newStub(factory, channel);
  }

  /**
   */
  public interface AsyncService {

    /**
     * <pre>
     * Outro animatrônico pede para entrar na seção crítica
     * </pre>
     */
    default void solicitarMutex(fnaf.proto.MutexRequest request,
        io.grpc.stub.StreamObserver<fnaf.proto.MutexResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getSolicitarMutexMethod(), responseObserver);
    }
  }

  /**
   * Base class for the server implementation of the service AnimatronicService.
   */
  public static abstract class AnimatronicServiceImplBase
      implements io.grpc.BindableService, AsyncService {

    @java.lang.Override public final io.grpc.ServerServiceDefinition bindService() {
      return AnimatronicServiceGrpc.bindService(this);
    }
  }

  /**
   * A stub to allow clients to do asynchronous rpc calls to service AnimatronicService.
   */
  public static final class AnimatronicServiceStub
      extends io.grpc.stub.AbstractAsyncStub<AnimatronicServiceStub> {
    private AnimatronicServiceStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected AnimatronicServiceStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new AnimatronicServiceStub(channel, callOptions);
    }

    /**
     * <pre>
     * Outro animatrônico pede para entrar na seção crítica
     * </pre>
     */
    public void solicitarMutex(fnaf.proto.MutexRequest request,
        io.grpc.stub.StreamObserver<fnaf.proto.MutexResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getSolicitarMutexMethod(), getCallOptions()), request, responseObserver);
    }
  }

  /**
   * A stub to allow clients to do synchronous rpc calls to service AnimatronicService.
   */
  public static final class AnimatronicServiceBlockingStub
      extends io.grpc.stub.AbstractBlockingStub<AnimatronicServiceBlockingStub> {
    private AnimatronicServiceBlockingStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected AnimatronicServiceBlockingStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new AnimatronicServiceBlockingStub(channel, callOptions);
    }

    /**
     * <pre>
     * Outro animatrônico pede para entrar na seção crítica
     * </pre>
     */
    public fnaf.proto.MutexResponse solicitarMutex(fnaf.proto.MutexRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getSolicitarMutexMethod(), getCallOptions(), request);
    }
  }

  /**
   * A stub to allow clients to do ListenableFuture-style rpc calls to service AnimatronicService.
   */
  public static final class AnimatronicServiceFutureStub
      extends io.grpc.stub.AbstractFutureStub<AnimatronicServiceFutureStub> {
    private AnimatronicServiceFutureStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected AnimatronicServiceFutureStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new AnimatronicServiceFutureStub(channel, callOptions);
    }

    /**
     * <pre>
     * Outro animatrônico pede para entrar na seção crítica
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<fnaf.proto.MutexResponse> solicitarMutex(
        fnaf.proto.MutexRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getSolicitarMutexMethod(), getCallOptions()), request);
    }
  }

  private static final int METHODID_SOLICITAR_MUTEX = 0;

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
        case METHODID_SOLICITAR_MUTEX:
          serviceImpl.solicitarMutex((fnaf.proto.MutexRequest) request,
              (io.grpc.stub.StreamObserver<fnaf.proto.MutexResponse>) responseObserver);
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
          getSolicitarMutexMethod(),
          io.grpc.stub.ServerCalls.asyncUnaryCall(
            new MethodHandlers<
              fnaf.proto.MutexRequest,
              fnaf.proto.MutexResponse>(
                service, METHODID_SOLICITAR_MUTEX)))
        .build();
  }

  private static abstract class AnimatronicServiceBaseDescriptorSupplier
      implements io.grpc.protobuf.ProtoFileDescriptorSupplier, io.grpc.protobuf.ProtoServiceDescriptorSupplier {
    AnimatronicServiceBaseDescriptorSupplier() {}

    @java.lang.Override
    public com.google.protobuf.Descriptors.FileDescriptor getFileDescriptor() {
      return fnaf.proto.FnafProto.getDescriptor();
    }

    @java.lang.Override
    public com.google.protobuf.Descriptors.ServiceDescriptor getServiceDescriptor() {
      return getFileDescriptor().findServiceByName("AnimatronicService");
    }
  }

  private static final class AnimatronicServiceFileDescriptorSupplier
      extends AnimatronicServiceBaseDescriptorSupplier {
    AnimatronicServiceFileDescriptorSupplier() {}
  }

  private static final class AnimatronicServiceMethodDescriptorSupplier
      extends AnimatronicServiceBaseDescriptorSupplier
      implements io.grpc.protobuf.ProtoMethodDescriptorSupplier {
    private final java.lang.String methodName;

    AnimatronicServiceMethodDescriptorSupplier(java.lang.String methodName) {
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
      synchronized (AnimatronicServiceGrpc.class) {
        result = serviceDescriptor;
        if (result == null) {
          serviceDescriptor = result = io.grpc.ServiceDescriptor.newBuilder(SERVICE_NAME)
              .setSchemaDescriptor(new AnimatronicServiceFileDescriptorSupplier())
              .addMethod(getSolicitarMutexMethod())
              .build();
        }
      }
    }
    return result;
  }
}
