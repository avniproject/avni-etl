package org.avniproject.etl.repository;

import org.avniproject.etl.domain.User;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;

import static org.avniproject.etl.repository.sql.SqlFile.readFile;

@Repository
public class UserRepository {
    private final String FIND_BY_UUID = readFile("sql/api/findByUuid.sql");
    private final String FIND_BY_USERNAME = readFile("sql/api/findByUsername.sql");

    private final JdbcTemplate jdbcTemplate;

    @Autowired
    public UserRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public User findByUsername(String username) {
        try {
            Map<String, Object> parameters = new HashMap<>(1);
            parameters.put("username", username);
            return new NamedParameterJdbcTemplate(jdbcTemplate).queryForObject(FIND_BY_USERNAME, parameters, this::mapUser);
        }
        catch (EmptyResultDataAccessException emptyResultDataAccessException) {
            return null;
        }
    }

    public User findByUuid(String userUUID) {
        Map<String, Object> parameters = new HashMap<>(1);
        parameters.put("uuid", userUUID);

        return new NamedParameterJdbcTemplate(jdbcTemplate).queryForObject(FIND_BY_UUID, parameters, this::mapUser);
    }

    private User mapUser(ResultSet rs, int rowNum) throws SQLException {
        return new User(rs.getLong("id"), rs.getString("username"), rs.getString("uuid"), rs.getLong("organisation_id"), rs.getBoolean("has_analytics_access"), rs.getBoolean("is_admin"));
    }
}
