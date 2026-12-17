/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.trino.connector.catalog;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableMap;
import io.trino.spi.TrinoException;
import java.util.Map;
import org.apache.gravitino.credential.Credential;
import org.apache.gravitino.trino.connector.GravitinoConfig;
import org.apache.gravitino.trino.connector.catalog.iceberg.IcebergConnectorAdapter;
import org.apache.gravitino.trino.connector.metadata.GravitinoCatalog;
import org.junit.jupiter.api.Test;

public class TestCatalogConnectorFactoryConfigReload {

  private static GravitinoConfig config(Map<String, String> extra) {
    return new GravitinoConfig(
        ImmutableMap.<String, String>builder()
            .put("gravitino.uri", "http://127.0.0.1:8090")
            .put("gravitino.metalake", "test")
            .putAll(extra)
            .build());
  }

  // A Hive-backed Iceberg catalog with no REST endpoint: it can only be loaded through legacy
  // backend translation, i.e. when REST routing is disabled.
  private static GravitinoCatalog hiveBackedIcebergCatalog() {
    return new GravitinoCatalog(
        "test",
        "lakehouse-iceberg",
        "iceberg5",
        ImmutableMap.of("catalog-backend", "hive", "uri", "thrift://hms:9083"),
        5L);
  }

  private static IcebergConnectorAdapter icebergAdapter(
      DefaultCatalogConnectorFactory factory, GravitinoCatalog catalog) {
    return (IcebergConnectorAdapter)
        factory.createCatalogConnectorContextBuilder(catalog).getConnectorAdapter();
  }

  @Test
  public void testUpdateConfigRebuildsIcebergAdapterWithNewRoutingFlag() throws Exception {
    // The factory is first built with REST routing enabled (the default) and no REST endpoint,
    // the state when a dynamic catalog creates the factory before the static config is applied.
    DefaultCatalogConnectorFactory factory =
        new DefaultCatalogConnectorFactory(config(ImmutableMap.of()));
    GravitinoCatalog catalog = hiveBackedIcebergCatalog();

    TrinoException before =
        assertThrows(
            TrinoException.class,
            () -> icebergAdapter(factory, catalog).buildInternalConnectorConfig(catalog, new Credential[0]));
    assertTrue(before.getMessage().contains("no Iceberg REST endpoint"));

    // The static connector re-applies the authoritative config, which disables REST routing.
    factory.updateConfig(config(ImmutableMap.of("gravitino.iceberg.rest-routing-enabled", "false")));

    // The rebuilt adapter now takes the legacy backend-translation path instead of failing.
    Map<String, String> connectorConfig =
        icebergAdapter(factory, catalog).buildInternalConnectorConfig(catalog, new Credential[0]);
    assertFalse(connectorConfig.isEmpty());
    assertTrue("hive_metastore".equals(connectorConfig.get("iceberg.catalog.type")));
  }
}
