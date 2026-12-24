package org.avniproject.etl.repository;

import org.avniproject.etl.BaseIntegrationTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.annotation.Transactional;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Transactional
public class UserRepositoryIntegrationTest extends BaseIntegrationTest {
    private static final int GROUP_WITH_ANALYTICS = 910001;
    private static final int GROUP_WITHOUT_ANALYTICS = 910002;

    @Autowired
    private UserRepository userRepository;

    @BeforeEach
    public void createGroups() {
        addGroup(GROUP_WITH_ANALYTICS, "Analysts");
        addGroup(GROUP_WITHOUT_ANALYTICS, "Field workers");
        jdbcTemplate.update("insert into group_privilege (uuid, group_id, privilege_id, allow, organisation_id, created_by_id, last_modified_by_id, created_date_time, last_modified_date_time) " +
                "values (uuid_generate_v4(), ?, (select id from privilege where name = 'Analytics'), true, 1, 1, 1, now(), now())", GROUP_WITH_ANALYTICS);
    }

    @Test
    public void userInAGroupWithAnalyticsHasAccess() {
        addUserInGroup(910011, "asha@example", 920001, GROUP_WITH_ANALYTICS);

        assertAnalyticsAccess(true, "asha@example");
    }

    @Test
    public void membershipNumberedLikeAGroupWithAnalyticsGivesNoAccess() {
        addUserInGroup(910012, "ravi@example", GROUP_WITH_ANALYTICS, GROUP_WITHOUT_ANALYTICS);

        assertAnalyticsAccess(false, "ravi@example");
    }

    private void assertAnalyticsAccess(boolean expected, String username) {
        assertEquals(expected, userRepository.findByUuid("uuid-" + username).isHasAnalyticsAccess(), "by uuid");
        assertEquals(expected, userRepository.findByUsername(username).isHasAnalyticsAccess(), "by username");
    }

    private void addGroup(int id, String name) {
        jdbcTemplate.update("insert into groups (id, uuid, name, organisation_id, has_all_privileges, created_by_id, last_modified_by_id, created_date_time, last_modified_date_time) " +
                "values (?, uuid_generate_v4(), ?, 1, false, 1, 1, now(), now())", id, name);
    }

    private void addUserInGroup(int userId, String username, int membershipId, int groupId) {
        jdbcTemplate.update("insert into users (id, uuid, username, name, organisation_id, operating_individual_scope) values (?, ?, ?, ?, 1, 'None')",
                userId, "uuid-" + username, username, username);
        jdbcTemplate.update("insert into user_group (id, uuid, user_id, group_id, organisation_id, created_by_id, last_modified_by_id, created_date_time, last_modified_date_time) " +
                "values (?, uuid_generate_v4(), ?, ?, 1, 1, 1, now(), now())", membershipId, userId, groupId);
    }
}
