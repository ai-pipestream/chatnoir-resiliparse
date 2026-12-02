package org.example.warcpipeline;

import fastwarc.v1.WarcServiceGrpc;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.grpc.client.ImportGrpcClients;

// [start-app]
@SpringBootApplication
@ImportGrpcClients(target = "fastwarc", types = WarcServiceGrpc.WarcServiceStub.class)
public class WarcPipelineApplication {

    public static void main(String[] args) {
        SpringApplication.run(WarcPipelineApplication.class, args);
    }
}
// [end-app]
