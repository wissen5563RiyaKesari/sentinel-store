package com.meridian.sentinel.store.migration;

import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.util.stream.Stream;

import liquibase.Liquibase;
import liquibase.database.Database;
import liquibase.database.DatabaseConnection;
import liquibase.database.DatabaseFactory;
import liquibase.database.OfflineConnection;
import liquibase.resource.ClassLoaderResourceAccessor;
import liquibase.resource.ResourceAccessor;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class LiquibaseChangelogTest {
    @ParameterizedTest
    @MethodSource("databaseTypes")
    void changelogValidatesForOfflineDatabaseType(String databaseType) throws Exception {
        ResourceAccessor resourceAccessor = new ClassLoaderResourceAccessor();
        String changeLogFile = "target/offline-" + databaseType + "-changelog.csv";
        DatabaseConnection connection = new OfflineConnection(
            "offline:" + databaseType + "?changeLogFile=" + changeLogFile, resourceAccessor);
        Database database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(connection);
        try {
            Liquibase liquibase = new Liquibase("db/changelog/db.changelog-master.xml", resourceAccessor, database);
            liquibase.validate();
        } finally {
            database.close();
        }
    }

    private static Stream<org.junit.jupiter.params.provider.Arguments> databaseTypes() {
        return Stream.of(arguments("oracle"), arguments("postgresql"));
    }
}