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

import com.google.auth.oauth2.GoogleCredentials;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableSet;
import org.apache.amoro.shade.guava32.com.google.common.collect.Maps;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.gcp.auth.GoogleAuthManager;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Per-catalog Google Cloud credentials from a service account JSON key stored with the catalog
 * (BigLake / GCS-backed catalogs).
 *
 * <p>The key stays on the Fusion server:
 *
 * <ul>
 *   <li>the BigLake REST login ({@link GoogleAuthManager}) reads it from a private, owner-only file
 *       written here, since Iceberg only accepts a path ({@code gcp.auth.credentials-path});
 *   <li>file access goes through {@link FusionGCSFileIO}, which builds Google credentials from the
 *       key in memory and, when serialized for optimizer executors, carries only a short-lived
 *       access token.
 * </ul>
 */
public final class GcpCredentials {

  /** Catalog property holding the service account JSON key. Secret: never logged or returned. */
  public static final String SERVICE_ACCOUNT_JSON = "fusion.gcp.service-account-json";

  /** Catalog property naming the catalog, so a FileIO can find its credentials on the server. */
  public static final String CATALOG_REF = "fusion.gcp.catalog-ref";

  static final String DEFAULT_SCOPES = GoogleAuthManager.DEFAULT_SCOPES;

  /** Properties never carried by a FileIO or sent to optimizer executors. */
  static final Set<String> SECRET_PROPERTIES =
      ImmutableSet.of(SERVICE_ACCOUNT_JSON, GoogleAuthManager.GCP_CREDENTIALS_PATH_PROPERTY);

  private static final String KEY_DIR_NAME = "fusion-gcp-credentials";

  /** Credentials by catalog, on the Fusion server only; empty on optimizer executors. */
  private static final Map<String, GoogleCredentials> REGISTRY = new ConcurrentHashMap<>();

  private GcpCredentials() {}

  /** Returns true if the properties carry a service account JSON key. */
  public static boolean hasServiceAccountJson(Map<String, String> properties) {
    String json = properties == null ? null : properties.get(SERVICE_ACCOUNT_JSON);
    return json != null && !json.trim().isEmpty();
  }

  /**
   * Prepares Iceberg catalog properties of a catalog that carries a service account JSON key: the
   * REST login reads the key from an owner-only file, and file access uses {@link FusionGCSFileIO}.
   * Properties without a key are returned unchanged.
   *
   * @param catalogName Fusion catalog name
   * @param properties Iceberg catalog properties
   * @return the properties to build the Iceberg catalog with
   */
  public static Map<String, String> applyCatalogCredentials(
      String catalogName, Map<String, String> properties) {
    if (!hasServiceAccountJson(properties)) {
      return properties;
    }
    String json = properties.get(SERVICE_ACCOUNT_JSON);
    // fail early, with a message that does not echo the key
    GoogleCredentials credentials = fromJson(json, scopes(properties));
    register(catalogName, credentials);

    Map<String, String> result = Maps.newHashMap(properties);
    result.put(
        GoogleAuthManager.GCP_CREDENTIALS_PATH_PROPERTY,
        writeKeyFile(catalogName, json).toString());
    result.put(CatalogProperties.FILE_IO_IMPL, FusionGCSFileIO.class.getName());
    result.put(CATALOG_REF, catalogName);
    return result;
  }

  /** Returns the properties without the key or its file path. */
  static Map<String, String> withoutSecrets(Map<String, String> properties) {
    Map<String, String> result = Maps.newHashMap(properties);
    SECRET_PROPERTIES.forEach(result::remove);
    return result;
  }

  static String scopes(Map<String, String> properties) {
    String scopes = properties.get(GoogleAuthManager.GCP_SCOPES_PROPERTY);
    return scopes == null || scopes.trim().isEmpty() ? DEFAULT_SCOPES : scopes;
  }

  static GoogleCredentials fromJson(String json, String scopes) {
    try {
      return GoogleCredentials.fromStream(
              new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)))
          .createScoped(Arrays.asList(scopes.trim().split("[\\s,]+")));
    } catch (IOException | RuntimeException e) {
      // do not include the cause message: parsers may echo parts of the input
      throw new IllegalArgumentException(
          "Invalid GCP service account JSON: it could not be parsed as Google credentials");
    }
  }

  static void register(String catalogName, GoogleCredentials credentials) {
    if (catalogName != null) {
      REGISTRY.put(catalogName, credentials);
    }
  }

  static GoogleCredentials registered(String catalogName) {
    return catalogName == null ? null : REGISTRY.get(catalogName);
  }

  /** Forgets a catalog's credentials and deletes its key file, e.g. when the catalog is dropped. */
  public static void forget(String catalogName) {
    if (catalogName == null) {
      return;
    }
    REGISTRY.remove(catalogName);
    try {
      Files.deleteIfExists(keyFile(catalogName));
    } catch (IOException e) {
      // best effort; the file is owner-only and rewritten on the next registration
    }
  }

  /** Writes the key to an owner-only file (one per catalog) and returns its path. */
  private static Path writeKeyFile(String catalogName, String json) {
    try {
      Path dir = keyDir();
      Path target = keyFile(catalogName);
      Path tmp = Files.createTempFile(dir, ".key-", ".tmp", ownerOnly());
      try {
        Files.write(tmp, json.getBytes(StandardCharsets.UTF_8));
        try {
          Files.move(
              tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
          Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
        }
      } finally {
        Files.deleteIfExists(tmp);
      }
      target.toFile().deleteOnExit();
      return target;
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to write GCP credentials file", e);
    }
  }

  private static Path keyDir() throws IOException {
    Path dir = Paths.get(System.getProperty("java.io.tmpdir"), KEY_DIR_NAME);
    try {
      Files.createDirectory(
          dir, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
    } catch (FileAlreadyExistsException e) {
      // created earlier
    } catch (UnsupportedOperationException e) {
      Files.createDirectories(dir);
    }
    return dir;
  }

  private static Path keyFile(String catalogName) throws IOException {
    return keyDir().resolve(sha256(catalogName) + ".json");
  }

  private static java.nio.file.attribute.FileAttribute<?>[] ownerOnly() {
    try {
      return new java.nio.file.attribute.FileAttribute<?>[] {
        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"))
      };
    } catch (UnsupportedOperationException e) {
      return new java.nio.file.attribute.FileAttribute<?>[0];
    }
  }

  private static String sha256(String value) {
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
