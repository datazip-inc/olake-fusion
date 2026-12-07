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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.gcp.auth.GoogleAuthManager;
import org.apache.iceberg.gcp.gcs.GCSFileIO;
import org.apache.iceberg.io.FileIO;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFilePermission;
import java.security.KeyPairGenerator;
import java.util.Base64;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

public class TestFusionGCSFileIO {

  private static final String CATALOG = "test_biglake_catalog";
  private static final String TOKEN = "ya29.test-short-lived-token";

  @AfterEach
  public void cleanup() {
    GcpCredentials.forget(CATALOG);
  }

  /** Registers static credentials with a token valid for two hours (no refresh needed). */
  private static void registerStaticCredentials() {
    GcpCredentials.register(
        CATALOG,
        GoogleCredentials.create(
            new AccessToken(TOKEN, new Date(System.currentTimeMillis() + 2 * 3600 * 1000L))));
  }

  private static FusionGCSFileIO serverFileIO(Map<String, String> extra) {
    Map<String, String> props = new HashMap<>(extra);
    props.put(GcpCredentials.CATALOG_REF, CATALOG);
    props.put(GCPProperties.GCS_PROJECT_ID, "test-project");
    FusionGCSFileIO io = new FusionGCSFileIO();
    io.initialize(props);
    return io;
  }

  private static byte[] serialize(Object o) throws Exception {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(o);
    }
    return bytes.toByteArray();
  }

  private static Object deserialize(byte[] bytes) throws Exception {
    try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
      return in.readObject();
    }
  }

  private static boolean contains(byte[] haystack, String needle) {
    return new String(haystack, StandardCharsets.ISO_8859_1).contains(needle);
  }

  @Test
  public void serializedFormCarriesTokenButNoSecrets() throws Exception {
    registerStaticCredentials();
    FusionGCSFileIO io =
        serverFileIO(
            Map.of(
                GcpCredentials.SERVICE_ACCOUNT_JSON, "{\"secret-marker\":\"do-not-serialize\"}",
                GoogleAuthManager.GCP_CREDENTIALS_PATH_PROPERTY, "/secret/path/key.json"));

    assertFalse(io.properties().containsKey(GcpCredentials.SERVICE_ACCOUNT_JSON));
    assertFalse(io.properties().containsKey(GoogleAuthManager.GCP_CREDENTIALS_PATH_PROPERTY));

    byte[] bytes = serialize(io);
    assertFalse(contains(bytes, "do-not-serialize"), "key must not be serialized");
    assertFalse(contains(bytes, "/secret/path/key.json"), "key path must not be serialized");
    assertTrue(contains(bytes, TOKEN), "short-lived token must be serialized");
  }

  @Test
  public void deserializesToTokenOnlyGcsFileIOOnExecutors() throws Exception {
    registerStaticCredentials();
    byte[] bytes = serialize(serverFileIO(Map.of()));

    // executors have no registered credentials
    GcpCredentials.forget(CATALOG);
    FileIO io = (FileIO) deserialize(bytes);

    assertEquals(GCSFileIO.class, io.getClass());
    assertEquals(TOKEN, io.properties().get(GCPProperties.GCS_OAUTH2_TOKEN));
    assertTrue(io.properties().containsKey(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT));
    assertEquals(
        "false", io.properties().get(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED));
    assertEquals("test-project", io.properties().get(GCPProperties.GCS_PROJECT_ID));
    assertFalse(io.properties().containsKey(GcpCredentials.SERVICE_ACCOUNT_JSON));
  }

  @Test
  public void reattachesToCatalogCredentialsOnServer() throws Exception {
    registerStaticCredentials();
    byte[] bytes = serialize(serverFileIO(Map.of()));

    FileIO io = (FileIO) deserialize(bytes);

    assertEquals(FusionGCSFileIO.class, io.getClass());
    assertFalse(io.properties().containsKey(GCPProperties.GCS_OAUTH2_TOKEN));
  }

  @Test
  public void requiresCredentials() {
    FusionGCSFileIO io = new FusionGCSFileIO();
    assertThrows(
        IllegalStateException.class,
        () -> io.initialize(Map.of(GcpCredentials.CATALOG_REF, CATALOG)));
  }

  @Test
  public void propertiesWithoutKeyAreUnchanged() {
    Map<String, String> props = Map.of(CatalogProperties.URI, "https://example");
    assertSame(props, GcpCredentials.applyCatalogCredentials(CATALOG, props));
  }

  @Test
  public void appliesCatalogCredentialsWithOwnerOnlyKeyFile() throws Exception {
    String json = serviceAccountJson();
    Map<String, String> props =
        GcpCredentials.applyCatalogCredentials(
            CATALOG,
            Map.of(GcpCredentials.SERVICE_ACCOUNT_JSON, json, CatalogProperties.URI, "https://x"));

    assertEquals(FusionGCSFileIO.class.getName(), props.get(CatalogProperties.FILE_IO_IMPL));
    assertEquals(CATALOG, props.get(GcpCredentials.CATALOG_REF));
    assertTrue(GcpCredentials.registered(CATALOG) != null);

    Path keyFile = Paths.get(props.get(GoogleAuthManager.GCP_CREDENTIALS_PATH_PROPERTY));
    assertEquals(json, Files.readString(keyFile));
    try {
      Set<PosixFilePermission> perms = Files.getPosixFilePermissions(keyFile);
      assertEquals(Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE), perms);
    } catch (UnsupportedOperationException e) {
      // non-POSIX file system
    }

    GcpCredentials.forget(CATALOG);
    assertFalse(Files.exists(keyFile));
    assertTrue(GcpCredentials.registered(CATALOG) == null);
  }

  @Test
  public void rejectsInvalidKeyWithoutEchoingIt() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                GcpCredentials.applyCatalogCredentials(
                    CATALOG,
                    Map.of(GcpCredentials.SERVICE_ACCOUNT_JSON, "{\"leaky\":\"secret-value\"}")));
    assertFalse(e.getMessage().contains("secret-value"));
  }

  /** A syntactically valid service account key with a throwaway RSA key (never used online). */
  private static String serviceAccountJson() throws Exception {
    KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(2048);
    String pem =
        "-----BEGIN PRIVATE KEY-----\\n"
            + Base64.getEncoder()
                .encodeToString(generator.generateKeyPair().getPrivate().getEncoded())
            + "\\n-----END PRIVATE KEY-----\\n";
    return "{\"type\":\"service_account\",\"project_id\":\"test-project\","
        + "\"private_key_id\":\"abc\",\"private_key\":\""
        + pem
        + "\",\"client_email\":\"test@test-project.iam.gserviceaccount.com\","
        + "\"client_id\":\"1\",\"token_uri\":\"https://oauth2.googleapis.com/token\"}";
  }
}
