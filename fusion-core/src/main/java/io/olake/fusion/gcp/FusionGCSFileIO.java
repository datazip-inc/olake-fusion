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

package io.olake.fusion.gcp;

import com.google.api.gax.rpc.FixedHeaderProvider;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableMap;
import org.apache.amoro.shade.guava32.com.google.common.collect.Maps;
import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.gcp.gcs.GCSFileIO;
import org.apache.iceberg.util.SerializableSupplier;

import java.io.IOException;
import java.io.ObjectStreamException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.util.Map;

/**
 * {@link GCSFileIO} for catalogs with a per-catalog service account JSON key.
 *
 * <p>On the Fusion server it reads and writes GCS with credentials built from the catalog's key;
 * the Google client refreshes them as needed, so the server never runs on an expired token.
 *
 * <p>When serialized (optimizing-task input sent to optimizers, or persisted with a process) it
 * replaces itself with a {@link SerializedForm} that carries a short-lived access token and no key.
 * Fusion serializes a task's input when an optimizer polls the task, so each task (and each retry)
 * starts with a fresh token. Deserialized on the server (e.g. after a restart), the form reattaches
 * to the catalog's credentials; on an optimizer executor it becomes a plain {@link GCSFileIO} with
 * the token.
 */
public class FusionGCSFileIO extends GCSFileIO {

  /** Refresh the token sent to executors if it has less than this left. */
  static final long MIN_TOKEN_VALIDITY_MS = 50L * 60 * 1000;

  private static final String USER_AGENT = "fusion-gcs-fileio";

  private final transient StorageFactory storageFactory;

  public FusionGCSFileIO() {
    this(new StorageFactory());
  }

  private FusionGCSFileIO(StorageFactory storageFactory) {
    super(storageFactory);
    this.storageFactory = storageFactory;
  }

  @Override
  public void initialize(Map<String, String> props) {
    String catalogRef = props.get(GcpCredentials.CATALOG_REF);
    // the catalog registered its credentials when it was built; fall back to the key itself
    GoogleCredentials credentials = GcpCredentials.registered(catalogRef);
    if (credentials == null && GcpCredentials.hasServiceAccountJson(props)) {
      credentials =
          GcpCredentials.fromJson(
              props.get(GcpCredentials.SERVICE_ACCOUNT_JSON), GcpCredentials.scopes(props));
    }
    Preconditions.checkState(
        credentials != null, "No GCP credentials found for catalog %s", catalogRef);
    GcpCredentials.register(catalogRef, credentials);

    Map<String, String> withoutSecrets = GcpCredentials.withoutSecrets(props);
    storageFactory.configure(credentials, withoutSecrets);
    super.initialize(withoutSecrets);
  }

  /** Serializes as a token-only form; the key never leaves the server. */
  protected Object writeReplace() throws ObjectStreamException {
    AccessToken token = storageFactory.freshToken();
    return new SerializedForm(
        properties(), token.getTokenValue(), token.getExpirationTime().getTime());
  }

  /** Builds the GCS client from the catalog's credentials. Never serialized itself. */
  static final class StorageFactory implements SerializableSupplier<Storage> {
    private transient GoogleCredentials credentials;
    private transient Map<String, String> properties;

    void configure(GoogleCredentials newCredentials, Map<String, String> newProperties) {
      this.credentials = newCredentials;
      this.properties = newProperties;
    }

    @Override
    public Storage get() {
      Preconditions.checkState(credentials != null, "FusionGCSFileIO is not initialized");
      StorageOptions.Builder builder =
          StorageOptions.newBuilder()
              .setCredentials(credentials)
              .setHeaderProvider(
                  FixedHeaderProvider.create(ImmutableMap.of("User-agent", USER_AGENT)));
      GCPProperties gcpProperties = new GCPProperties(properties);
      gcpProperties.projectId().ifPresent(builder::setProjectId);
      gcpProperties.serviceHost().ifPresent(builder::setHost);
      return builder.build().getService();
    }

    /** Returns an access token valid for at least {@link #MIN_TOKEN_VALIDITY_MS}. */
    synchronized AccessToken freshToken() {
      Preconditions.checkState(credentials != null, "FusionGCSFileIO is not initialized");
      try {
        AccessToken token = credentials.getAccessToken();
        if (token == null
            || token.getExpirationTime() == null
            || token.getExpirationTime().getTime() - System.currentTimeMillis()
                < MIN_TOKEN_VALIDITY_MS) {
          credentials.refresh();
          token = credentials.getAccessToken();
        }
        return token;
      } catch (IOException e) {
        throw new UncheckedIOException("Failed to get a GCP access token", e);
      }
    }
  }

  /** What a {@link FusionGCSFileIO} serializes to: properties without secrets plus a token. */
  static final class SerializedForm implements Serializable {
    private static final long serialVersionUID = 1L;

    private final Map<String, String> properties;
    private final String token;
    private final long tokenExpiresAtMillis;

    SerializedForm(Map<String, String> properties, String token, long tokenExpiresAtMillis) {
      this.properties = Maps.newHashMap(properties);
      this.token = token;
      this.tokenExpiresAtMillis = tokenExpiresAtMillis;
    }

    private Object readResolve() throws ObjectStreamException {
      if (GcpCredentials.registered(properties.get(GcpCredentials.CATALOG_REF)) != null) {
        // on the Fusion server: use the catalog's own credentials again
        FusionGCSFileIO io = new FusionGCSFileIO();
        io.initialize(properties);
        return io;
      }

      // on an optimizer executor: a plain GCSFileIO with the short-lived token
      Map<String, String> withToken = Maps.newHashMap(properties);
      withToken.put(GCPProperties.GCS_OAUTH2_TOKEN, token);
      withToken.put(
          GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT, String.valueOf(tokenExpiresAtMillis));
      withToken.put(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED, "false");
      GCSFileIO io = new GCSFileIO();
      io.initialize(withToken);
      return io;
    }
  }
}
