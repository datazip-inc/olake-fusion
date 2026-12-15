/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * Modified by Datazip Inc. in 2026
 */

package io.olake.fusion.benchmark;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.time.Duration;

/**
 * Reads Kubernetes objects as JSON by API path (R14). Inside the cluster it calls the API server
 * with the pod's service-account token; on the operator's machine it runs {@code kubectl get
 * --raw}.
 */
interface KubernetesReader {
  String SERVICE_ACCOUNT_DIR = "/var/run/secrets/kubernetes.io/serviceaccount";

  /** The object's JSON, or null when it does not exist (E20). */
  String get(String apiPath);

  static KubernetesReader create(Kubectl kubectl) {
    String host = System.getenv("KUBERNETES_SERVICE_HOST");
    return host == null
        ? kubectlReader(kubectl)
        : inCluster(host, System.getenv("KUBERNETES_SERVICE_PORT"));
  }

  static String deployment(String namespace, String name) {
    return "/apis/apps/v1/namespaces/" + namespace + "/deployments/" + name;
  }

  static String configMap(String namespace, String name) {
    return "/api/v1/namespaces/" + namespace + "/configmaps/" + name;
  }

  static String cronJob(String namespace, String name) {
    return "/apis/batch/v1/namespaces/" + namespace + "/cronjobs/" + name;
  }

  private static KubernetesReader kubectlReader(Kubectl kubectl) {
    return path -> {
      try {
        return kubectl.run("get", "--raw", path);
      } catch (BenchmarkException e) {
        if (e.getMessage().contains("NotFound")) {
          return null;
        }
        throw e;
      }
    };
  }

  private static KubernetesReader inCluster(String host, String port) {
    HttpClient http;
    String token;
    try {
      token =
          Files.readString(Path.of(SERVICE_ACCOUNT_DIR, "token"), StandardCharsets.UTF_8).trim();
      http =
          HttpClient.newBuilder()
              .sslContext(clusterCa(Path.of(SERVICE_ACCOUNT_DIR, "ca.crt")))
              .connectTimeout(Duration.ofSeconds(10))
              .build();
    } catch (IOException | GeneralSecurityException e) {
      throw new BenchmarkException("Cannot use the pod's service account: " + e.getMessage());
    }
    String base = "https://" + host + ":" + (port == null ? "443" : port);
    return path -> {
      HttpRequest request =
          HttpRequest.newBuilder(URI.create(base + path))
              .header("Authorization", "Bearer " + token)
              .timeout(Duration.ofSeconds(30))
              .GET()
              .build();
      try {
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() == 404) {
          return null;
        }
        if (response.statusCode() != 200) {
          throw new BenchmarkException(
              "Kubernetes API returned " + response.statusCode() + " for " + path);
        }
        return response.body();
      } catch (IOException e) {
        throw new BenchmarkException("Kubernetes API call failed for " + path + ": " + describe(e));
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new BenchmarkException("Kubernetes API call interrupted: " + path);
      }
    };
  }

  private static SSLContext clusterCa(Path caFile) throws IOException, GeneralSecurityException {
    KeyStore trust = KeyStore.getInstance(KeyStore.getDefaultType());
    trust.load(null, null);
    try (InputStream in = Files.newInputStream(caFile)) {
      trust.setCertificateEntry(
          "kubernetes", CertificateFactory.getInstance("X.509").generateCertificate(in));
    }
    TrustManagerFactory factory =
        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    factory.init(trust);
    SSLContext context = SSLContext.getInstance("TLS");
    context.init(null, factory.getTrustManagers(), null);
    return context;
  }

  /** A connection refused has no message; name the exception instead. */
  static String describe(Exception e) {
    return e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
  }
}
