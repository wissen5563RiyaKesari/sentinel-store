package com.meridian.sentinel.store.schema;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Statement;

import org.junit.jupiter.api.Test;

class SchemaContextTest {
    @Test
    void mapsPostgresPublicAndOraclePublicToTheirRealSchemas() throws Exception {
        assertEquals("SENTINEL", SchemaContext.oracleSchemaName("public"));
        assertEquals("CUSTOM", SchemaContext.oracleSchemaName("custom"));

        Connection connection = mock(Connection.class);
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        Statement statement = mock(Statement.class);
        when(connection.getMetaData()).thenReturn(metadata);
        when(metadata.getDatabaseProductName()).thenReturn("PostgreSQL");
        when(connection.createStatement()).thenReturn(statement);

        SchemaContext.Selection postgres = SchemaContext.select(connection, "public");

        assertEquals("PostgreSQL", postgres.database());
        assertEquals("\"public\".", postgres.qualification());
        verify(statement).execute("SET search_path TO \"public\"");
    }

    @Test
    void activatesOracleSentinelSchemaOnTheSuppliedConnection() throws Exception {
        Connection connection = mock(Connection.class);
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        Statement statement = mock(Statement.class);
        when(connection.getMetaData()).thenReturn(metadata);
        when(metadata.getDatabaseProductName()).thenReturn("Oracle");
        when(connection.createStatement()).thenReturn(statement);

        SchemaContext.Selection oracle = SchemaContext.select(connection, "public");

        assertEquals("Oracle", oracle.database());
        assertEquals("SENTINEL.", oracle.qualification());
        verify(statement).execute("ALTER SESSION SET CURRENT_SCHEMA = SENTINEL");
    }

    @Test
    void rejectsMalformedSchemaNames() {
        assertThrows(IllegalArgumentException.class,
                () -> SchemaContext.validateSchema("public;DROP TABLE x"));
        assertThrows(IllegalArgumentException.class,
                () -> SchemaContext.validateSchema(""));
    }
}
