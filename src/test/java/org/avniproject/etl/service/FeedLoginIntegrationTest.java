package org.avniproject.etl.service;

import org.apache.log4j.AppenderSkeleton;
import org.apache.log4j.Logger;
import org.apache.log4j.spi.LoggingEvent;
import org.avniproject.etl.BaseIntegrationTest;
import org.avniproject.etl.domain.OrganisationIdentity;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.test.context.jdbc.Sql;

import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.not;

@Sql({"/test-data-teardown.sql", "/test-data.sql"})
@Sql(scripts = {"/test-data-teardown.sql"}, executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
public class FeedLoginIntegrationTest extends BaseIntegrationTest {
    private static final String INSUFFICIENT_PRIVILEGE = "42501";
    private static final List<String> FEED_LOGINS = List.of("orgc_feed", "orgb_feed", "og_feed");

    @Autowired
    private EtlService etlService;

    // Roles belong to the database server, so the teardown scripts do not remove them.
    @BeforeEach
    @AfterEach
    public void dropFeedLogins() {
        FEED_LOGINS.forEach(this::dropLogin);
    }

    @Test
    public void feedLoginCanOnlyReadANewTable() {
        createLogin("orgc_feed");
        runOrgc();
        jdbcTemplate.execute("grant usage on schema orgc to orgc_feed");

        assertThat(sqlStateAs("orgc_feed", "select count(*) from orgc.goat"), equalTo(null));
        assertThat(sqlStateAs("orgc_feed", "insert into orgc.goat (id) values (1)"), equalTo(INSUFFICIENT_PRIVILEGE));
        assertThat(sqlStateAs("orgc_feed", "delete from orgc.goat"), equalTo(INSUFFICIENT_PRIVILEGE));
    }

    @Test
    public void runsAsBeforeWithoutAFeedLogin() {
        runOrgc();

        assertThat(countOfRowsIn("orgc.goat"), equalTo(1L));
        assertThat(feedGranteesIn("orgc"), empty());
    }

    @Test
    public void logsWhetherTheFeedLoginWasFound() {
        List<String> messages = new ArrayList<>();
        AppenderSkeleton appender = new AppenderSkeleton() {
            @Override
            protected void append(LoggingEvent event) {
                messages.add(event.getRenderedMessage());
            }

            @Override
            public void close() {
            }

            @Override
            public boolean requiresLayout() {
                return false;
            }
        };
        Logger logger = Logger.getLogger(SchemaMigrationService.class);
        logger.addAppender(appender);
        try {
            runOrgc();
            assertThat(messages, hasItem("Feed login orgc_feed not found"));
            assertThat(messages, not(hasItem("Feed login orgc_feed found")));

            messages.clear();
            createLogin("orgc_feed");
            runOrgc();
            assertThat(messages, hasItem("Feed login orgc_feed found"));
        } finally {
            logger.removeAppender(appender);
        }
    }

    @Test
    public void existingTablesGetOneIndexEachOnce() {
        runOrgc();
        assertEachTableHasIndexes("orgc", 0L);

        createLogin("orgc_feed");
        runOrgc();
        assertEachTableHasIndexes("orgc", 1L);

        runOrgc();
        assertEachTableHasIndexes("orgc", 1L);
    }

    @Test
    public void newTablesAreIndexedOnTheFirstRun() {
        createLogin("orgc_feed");
        runOrgc();

        assertEachTableHasIndexes("orgc", 1L);
        assertThat(countOfRowsIn("orgc.media_analysis"), equalTo(0L));
        assertThat("media_analysis has no last-changed time to index",
                lastChangedIndexesIn("orgc").keySet(), not(hasItem("media_analysis")));
    }

    @Test
    public void anotherOrganisationGetsNothing() {
        createLogin("orgb_feed");
        runOrgc();

        assertEachTableHasIndexes("orgc", 0L);
        assertThat(feedGranteesIn("orgc"), empty());
    }

    @Test
    public void recreatedLoginAddsNoSecondIndex() {
        createLogin("orgc_feed");
        runOrgc();
        dropLogin("orgc_feed");
        runOrgc();
        assertEachTableHasIndexes("orgc", 1L);

        createLogin("orgc_feed");
        runOrgc();
        assertEachTableHasIndexes("orgc", 1L);
    }

    @Test
    @Sql({"/test-data-teardown.sql", "/organisation-group-teardown.sql", "/organisation-group.sql"})
    @Sql(scripts = {"/test-data-teardown.sql", "/organisation-group-teardown.sql"}, executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
    public void groupMembersShareOneIndexPerTable() {
        createLogin("og_feed");
        etlService.runForOrganisationGroup("og");

        assertEachTableHasIndexes("og", 1L);
    }

    private void runOrgc() {
        etlService.runFor(OrganisationIdentity.createForOrganisation("orgc", "orgc", "orgc"));
    }

    private void createLogin(String name) {
        jdbcTemplate.execute(String.format("create role %s login", name));
        // Lets the test switch to the login, and drop what it was granted.
        jdbcTemplate.execute(String.format("grant %s to openchs", name));
    }

    private void dropLogin(String name) {
        Boolean exists = jdbcTemplate.queryForObject("select exists (select 1 from pg_roles where rolname = ?)", Boolean.class, name);
        if (Boolean.TRUE.equals(exists)) {
            jdbcTemplate.execute(String.format("drop owned by %s", name));
            jdbcTemplate.execute(String.format("drop role %s", name));
        }
    }

    private List<String> feedGranteesIn(String schema) {
        return jdbcTemplate.queryForList("select distinct grantee::text from information_schema.role_table_grants " +
                "where table_schema = ? and grantee like '%\\_feed'", String.class, schema);
    }

    private void assertEachTableHasIndexes(String schema, Long expected) {
        Map<String, Long> indexes = lastChangedIndexesIn(schema);
        assertThat(indexes.keySet(), hasItems("person", "address", "users"));
        assertThat(indexes.toString(), new HashSet<>(indexes.values()), equalTo(Set.of(expected)));
    }

    /** For each table with a last-changed time, how many indexes it has on that column alone. */
    private Map<String, Long> lastChangedIndexesIn(String schema) {
        Map<String, Long> indexes = new TreeMap<>();
        jdbcTemplate.query("""
                select c.relname, count(i.indexrelid) as index_count
                from pg_class c
                         join pg_attribute a on a.attrelid = c.oid and a.attname = 'last_modified_date_time'
                         left join pg_index i on i.indrelid = c.oid and i.indnatts = 1 and i.indkey[0] = a.attnum
                where c.relnamespace = ?::regnamespace
                  and c.relkind = 'r'
                group by c.relname""", (RowCallbackHandler) rs -> indexes.put(rs.getString("relname"), rs.getLong("index_count")), schema);
        return indexes;
    }

    /** Returns null when the statement succeeds. */
    private String sqlStateAs(String login, String sql) {
        return jdbcTemplate.execute((ConnectionCallback<String>) connection -> {
            try (Statement statement = connection.createStatement()) {
                statement.execute(String.format("set role %s", login));
                try {
                    statement.execute(sql);
                    return null;
                } catch (SQLException e) {
                    return e.getSQLState();
                } finally {
                    statement.execute("reset role");
                }
            }
        });
    }
}
