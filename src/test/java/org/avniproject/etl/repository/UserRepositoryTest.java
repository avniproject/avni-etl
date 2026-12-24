package org.avniproject.etl.repository;

import org.avniproject.etl.domain.User;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.PreparedStatementCreator;
import org.springframework.jdbc.core.RowMapper;

import java.sql.ResultSet;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class UserRepositoryTest {
    private final ExecutorService executor = Executors.newFixedThreadPool(2);

    @AfterEach
    public void stopThreads() {
        executor.shutdownNow();
    }

    @Test
    public void twoLookupsAtOnceEachGetTheirOwnUserByUuid() throws Exception {
        assertEachLookupGetsItsOwnUser(repository -> repository.findByUuid("any"));
    }

    @Test
    public void twoLookupsAtOnceEachGetTheirOwnUserByUsername() throws Exception {
        assertEachLookupGetsItsOwnUser(repository -> repository.findByUsername("any"));
    }

    @Test
    public void unknownUsernameGivesNoUser() {
        JdbcTemplate noRows = new JdbcTemplate() {
            @Override
            public <T> List<T> query(PreparedStatementCreator psc, RowMapper<T> rowMapper) {
                return List.of();
            }
        };

        assertNull(new UserRepository(noRows).findByUsername("nobody"));
    }

    private void assertEachLookupGetsItsOwnUser(Function<UserRepository, User> lookup) throws Exception {
        TwoLookupsAtOnce jdbcTemplate = new TwoLookupsAtOnce();
        UserRepository repository = new UserRepository(jdbcTemplate);

        Future<User> first = executor.submit(lookupFinding("uuid-a", jdbcTemplate, repository, lookup));
        Future<User> second = executor.submit(lookupFinding("uuid-b", jdbcTemplate, repository, lookup));

        assertEquals("uuid-a", first.get(20, TimeUnit.SECONDS).getUuid());
        assertEquals("uuid-b", second.get(20, TimeUnit.SECONDS).getUuid());
    }

    private Callable<User> lookupFinding(String uuid, TwoLookupsAtOnce jdbcTemplate, UserRepository repository, Function<UserRepository, User> lookup) {
        return () -> {
            jdbcTemplate.rowForThisThread.set(uuid);
            return lookup.apply(repository);
        };
    }

    /**
     * Holds each lookup after it has read its row until the other one has read its row too.
     */
    private static class TwoLookupsAtOnce extends JdbcTemplate {
        private final ThreadLocal<String> rowForThisThread = new ThreadLocal<>();
        private final CyclicBarrier bothRowsRead = new CyclicBarrier(2);

        @Override
        public <T> List<T> query(PreparedStatementCreator psc, RowMapper<T> rowMapper) {
            try {
                ResultSet row = mock(ResultSet.class);
                when(row.getString("uuid")).thenReturn(rowForThisThread.get());
                T mapped = rowMapper.mapRow(row, 0);
                bothRowsRead.await(10, TimeUnit.SECONDS);
                return List.of(mapped);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
    }
}
