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

package io.olake.fusion.server.persistence;

import static com.github.pagehelper.page.PageAutoDialect.registerDialectAlias;

import com.github.pagehelper.PageInterceptor;
import com.github.pagehelper.dialect.helper.PostgreSqlDialect;
import io.olake.fusion.server.persistence.mapper.ApiTokensMapper;
import io.olake.fusion.server.persistence.mapper.CatalogMetaMapper;
import io.olake.fusion.server.persistence.mapper.OptimizerMapper;
import io.olake.fusion.server.persistence.mapper.OptimizingProcessMapper;
import io.olake.fusion.server.persistence.mapper.PlatformPropertyMapper;
import io.olake.fusion.server.persistence.mapper.ResourceMapper;
import io.olake.fusion.server.persistence.mapper.SnapshotExpiryProcessMapper;
import io.olake.fusion.server.persistence.mapper.TableHealthHistoryMapper;
import io.olake.fusion.server.persistence.mapper.TableHealthPartitionMapper;
import io.olake.fusion.server.persistence.mapper.TableMetaMapper;
import io.olake.fusion.server.persistence.mapper.TableProcessMapper;
import io.olake.fusion.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.ibatis.mapping.DatabaseIdProvider;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.mapping.VendorDatabaseIdProvider;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.ibatis.session.SqlSessionFactoryBuilder;
import org.apache.ibatis.transaction.TransactionFactory;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;

import javax.sql.DataSource;

import java.sql.SQLException;
import java.util.Properties;

public class SqlSessionFactoryProvider {
  private static final SqlSessionFactoryProvider INSTANCE = new SqlSessionFactoryProvider();

  public static SqlSessionFactoryProvider getInstance() {
    return INSTANCE;
  }

  private volatile SqlSessionFactory sqlSessionFactory;

  public void init(DataSource dataSource) throws SQLException {
    registerDialectAliases();

    TransactionFactory transactionFactory = new JdbcTransactionFactory();
    Environment environment = new Environment("develop", transactionFactory, dataSource);
    Configuration configuration = new Configuration(environment);
    configuration.addMapper(TableMetaMapper.class);
    configuration.addMapper(OptimizingProcessMapper.class);
    configuration.addMapper(CatalogMetaMapper.class);
    configuration.addMapper(OptimizerMapper.class);
    configuration.addMapper(ApiTokensMapper.class);
    configuration.addMapper(PlatformPropertyMapper.class);
    configuration.addMapper(ResourceMapper.class);
    configuration.addMapper(TableProcessMapper.class);
    configuration.addMapper(SnapshotExpiryProcessMapper.class);
    configuration.addMapper(TableRuntimeMapper.class);
    configuration.addMapper(TableHealthHistoryMapper.class);
    configuration.addMapper(TableHealthPartitionMapper.class);

    PageInterceptor interceptor = new PageInterceptor();
    Properties interceptorProperties = new Properties();
    interceptorProperties.setProperty("reasonable", "false");
    interceptor.setProperties(interceptorProperties);
    configuration.addInterceptor(interceptor);

    DatabaseIdProvider provider = new VendorDatabaseIdProvider();
    Properties properties = new Properties();
    properties.setProperty("PostgreSQL", "postgres");
    provider.setProperties(properties);
    configuration.setDatabaseId(provider.getDatabaseId(dataSource));
    if (sqlSessionFactory == null) {
      synchronized (this) {
        if (sqlSessionFactory == null) {
          sqlSessionFactory = new SqlSessionFactoryBuilder().build(configuration);
        }
      }
    }
  }

  private void registerDialectAliases() {
    registerDialectAlias("postgres", PostgreSqlDialect.class);
  }

  public SqlSessionFactory get() {
    Preconditions.checkState(
        sqlSessionFactory != null, "Persistent configuration is not initialized yet.");
    return sqlSessionFactory;
  }
}
