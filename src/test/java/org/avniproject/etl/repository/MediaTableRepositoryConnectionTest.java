package org.avniproject.etl.repository;

import org.avniproject.etl.builder.OrganisationIdentityBuilder;
import org.avniproject.etl.domain.OrgIdentityContextHolder;
import org.avniproject.etl.dto.MediaSearchRequest;
import org.avniproject.etl.repository.service.MediaTableRepositoryService;
import org.avniproject.etl.repository.sql.Page;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.AbstractDataSource;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class MediaTableRepositoryConnectionTest {
    @BeforeEach
    public void setOrganisation() {
        OrgIdentityContextHolder.setContext(new OrganisationIdentityBuilder().withSchemaName("goonj").build());
    }

    @AfterEach
    public void clearOrganisation() {
        OrgIdentityContextHolder.clear();
    }

    @Test
    public void imageDataIsReadOnTheConnectionThatHasTheOrganisationsRole() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext(TestConfiguration.class)) {
            context.getBean(MediaTableRepository.class).getImageData(new MediaSearchRequest(), new Page(0, 10));

            assertEquals(List.of("1: set role", "1: SELECT media.id", "1: reset role;"), context.getBean(NewConnectionEachTime.class).statements);
        }
    }

    @Configuration
    @EnableTransactionManagement(proxyTargetClass = true)
    static class TestConfiguration {
        @Bean
        NewConnectionEachTime dataSource() {
            return new NewConnectionEachTime();
        }

        @Bean
        PlatformTransactionManager transactionManager(NewConnectionEachTime dataSource) {
            return new DataSourceTransactionManager(dataSource);
        }

        @Bean
        MediaTableRepository mediaTableRepository(NewConnectionEachTime dataSource) {
            SchemaMetadataRepository schemaMetadataRepository = mock(SchemaMetadataRepository.class);
            return new MediaTableRepository(new JdbcTemplate(dataSource), mock(MediaTableRepositoryService.class), schemaMetadataRepository);
        }
    }

    /**
     * A busy pool can answer every request with a different connection. This one always does, and
     * records the first two words of each statement with the number of the connection it ran on.
     */
    static class NewConnectionEachTime extends AbstractDataSource {
        private final List<String> statements = new ArrayList<>();
        private int connections = 0;

        @Override
        public Connection getConnection() throws SQLException {
            int number = ++connections;
            Connection connection = mock(Connection.class);
            Statement statement = mock(Statement.class);
            when(connection.createStatement()).thenReturn(statement);
            when(statement.execute(anyString())).thenAnswer(call -> {
                record(number, call.getArgument(0));
                return false;
            });
            when(connection.prepareStatement(anyString())).thenAnswer(call -> {
                record(number, call.getArgument(0));
                PreparedStatement query = mock(PreparedStatement.class);
                ResultSet noRows = mock(ResultSet.class);
                when(query.executeQuery()).thenReturn(noRows);
                return query;
            });
            return connection;
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return getConnection();
        }

        private void record(int connection, String sql) {
            String[] words = sql.trim().split("\\s+");
            statements.add(connection + ": " + words[0] + " " + words[1]);
        }
    }
}
