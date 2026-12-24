package org.avniproject.etl.repository.sql;

import org.avniproject.etl.BaseIntegrationTest;
import org.avniproject.etl.builder.OrganisationIdentityBuilder;
import org.avniproject.etl.domain.OrgIdentityContextHolder;
import org.avniproject.etl.dto.ConceptFilterSearch;
import org.avniproject.etl.dto.MediaSearchRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.transaction.annotation.Transactional;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Runs the search and count queries on Postgres, on tables made for the test and rolled back after it.
 */
@Transactional
public class MediaSearchIntegrationTest extends BaseIntegrationTest {
    private static final String SCHEMA = "media_search_test";

    @BeforeEach
    public void createMedia() {
        OrgIdentityContextHolder.setContext(new OrganisationIdentityBuilder().withSchemaName(SCHEMA).build());
        jdbcTemplate.execute("create schema " + SCHEMA);
        jdbcTemplate.execute("create table " + SCHEMA + ".address (id integer primary key, \"District\" text)");
        jdbcTemplate.execute("create table " + SCHEMA + ".media (id integer primary key, uuid text, subject_first_name text, subject_last_name text, " +
                "subject_middle_name text, is_voided boolean, created_by_id integer, last_modified_by_id integer, created_date_time timestamptz, " +
                "last_modified_date_time timestamptz, organisation_id integer, image_url text, sync_parameter_key1 text, sync_parameter_key2 text, " +
                "sync_parameter_value1 text, sync_parameter_value2 text, subject_type_name text, encounter_type_name text, program_name text, " +
                "concept_name text, entity_id integer, media_metadata json, question_group_concept_name text, repeatable_question_group_index integer, address_id integer)");
        jdbcTemplate.execute("create table " + SCHEMA + ".visit (id integer primary key, notes text, colour text, weight numeric, people integer, seen_on date)");
        jdbcTemplate.execute("insert into " + SCHEMA + ".address values (1, 'North')");
        addVisit(1, "Asha", "O'Brien", "red shirt", "Red", "3", 3, "2026-12-01");
        addVisit(2, "Asha", "Rao", "it's a red bag", "Farmer's green", "15", 15, "2026-12-10");
        addVisit(3, "Ravi", "Rao", "blue shirt", "Blue", "100", 100, "2026-12-20");
    }

    @AfterEach
    public void clearContext() {
        OrgIdentityContextHolder.clear();
    }

    @Test
    public void subjectNameWithAnApostrophe() {
        assertFinds(named("O'Brien"), "photo-1");
    }

    @Test
    public void everyWordOfTheSubjectNameMustMatch() {
        assertFinds(named("asha rao"), "photo-2");
    }

    @Test
    public void quotedConditionInTheSubjectNameFindsNothing() {
        assertFinds(named("x'/**/OR/**/'%'='"));
    }

    @Test
    public void textAnswer() {
        assertFinds(filteredBy(text("notes", "RED")), "photo-2", "photo-1");
    }

    @Test
    public void textAnswerWithAnApostrophe() {
        assertFinds(filteredBy(text("notes", "it's")), "photo-2");
    }

    @Test
    public void everyValueOfATextFilterMustMatch() {
        assertFinds(filteredBy(text("notes", "red", "shirt")), "photo-1");
    }

    @Test
    public void missingValueInATextFilterIsIgnored() {
        assertFinds(filteredBy(text("notes", null, "blue")), "photo-3");
    }

    @Test
    public void wildcardsInATextFilterKeepWorking() {
        assertFinds(filteredBy(text("notes", "red%ba_")), "photo-2");
    }

    @Test
    public void quotedConditionInAFilterFindsNothing() {
        assertFinds(filteredBy(text("notes", "x' OR '%'='")));
    }

    @Test
    public void quotedConditionInACodedFilterFindsNothing() {
        assertFinds(filteredBy(coded("colour", "x') OR ('1'='1")));
    }

    @Test
    public void codedAnswers() {
        assertFinds(filteredBy(coded("colour", "Red", "Blue")), "photo-3", "photo-1");
    }

    @Test
    public void codedAnswerWithAnApostrophe() {
        assertFinds(filteredBy(coded("colour", "Farmer's green", "Blue")), "photo-3", "photo-2");
    }

    @Test
    public void codedFilterOnANumberColumn() {
        assertFinds(filteredBy(coded("people", "3", "100")), "photo-3", "photo-1");
    }

    @Test
    public void decimalNumberRange() {
        assertFinds(filteredBy(range("weight", "2", "20")), "photo-2", "photo-1");
    }

    @Test
    public void wholeNumberRange() {
        assertFinds(filteredBy(range("people", "2", "20")), "photo-2", "photo-1");
    }

    @Test
    public void dateRange() {
        assertFinds(filteredBy(range("seen_on", "2026-12-05", "2026-12-20")), "photo-3", "photo-2");
    }

    @Test
    public void nameAndSeveralFiltersTogether() {
        assertFinds(named("Asha").withSearchConceptFilters(Arrays.asList(
                text("notes", "red"), range("weight", "2", "20"), coded("colour", "Red", "Blue"), range("seen_on", "2026-11-01", "2026-12-31"))), "photo-1");
    }

    private void assertFinds(MediaSearchQueryBuilder builder, String... uuids) {
        NamedParameterJdbcTemplate template = new NamedParameterJdbcTemplate(jdbcTemplate);
        Query search = builder.build();
        assertEquals(List.of(uuids), template.query(search.sql(), search.parameters(), (rs, rowNum) -> rs.getString("uuid")));
        Query count = builder.buildCountQuery();
        assertEquals(uuids.length, template.queryForObject(count.sql(), count.parameters(), Integer.class));
    }

    private static MediaSearchQueryBuilder named(String subjectName) {
        MediaSearchRequest request = new MediaSearchRequest();
        request.setSubjectName(subjectName);
        return new MediaSearchQueryBuilder().withMediaSearchRequest(request);
    }

    private static MediaSearchQueryBuilder filteredBy(ConceptFilterSearch filter) {
        return new MediaSearchQueryBuilder().withSearchConceptFilters(List.of(filter));
    }

    private static ConceptFilterSearch text(String column, String... values) {
        return new ConceptFilterSearch("visit", column, Arrays.asList(values), null, null, false, false);
    }

    private static ConceptFilterSearch coded(String column, String... values) {
        return new ConceptFilterSearch("visit", column, Arrays.asList(values), null, null, false, true);
    }

    private static ConceptFilterSearch range(String column, String from, String to) {
        return new ConceptFilterSearch("visit", column, null, from, to, false, true);
    }

    private void addVisit(int id, String firstName, String lastName, String notes, String colour, String weight, int people, String seenOn) {
        jdbcTemplate.update("insert into " + SCHEMA + ".visit values (?, ?, ?, ?::numeric, ?, ?::date)", id, notes, colour, weight, people, seenOn);
        jdbcTemplate.update("insert into " + SCHEMA + ".media (id, uuid, subject_first_name, subject_last_name, is_voided, image_url, entity_id, address_id, created_date_time) " +
                "values (?, ?, ?, ?, false, 'https://photos.example.org/' || ?, ?, 1, ?::timestamptz)", id, "photo-" + id, firstName, lastName, id, id, seenOn);
    }
}
