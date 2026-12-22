package org.avniproject.etl.repository;

import org.avniproject.etl.BaseIntegrationTest;
import org.avniproject.etl.domain.OrgIdentityContextHolder;
import org.avniproject.etl.domain.OrganisationIdentity;
import org.avniproject.etl.domain.metadata.*;
import org.avniproject.etl.domain.metadata.diff.Diff;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.jdbc.Sql;

import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

public class SchemaMetadataRepositoryTest extends BaseIntegrationTest {

    @Autowired
    private SchemaMetadataRepository schemaMetadataRepository;

    @BeforeEach
    public void before() {
        OrganisationIdentity orgb = OrganisationIdentity.createForOrganisation("orgc", "orgc", "orgc");
        OrgIdentityContextHolder.setContext(orgb);
    }

    @Test
    @Sql({"/test-data-teardown.sql", "/test-data.sql"})
    @Sql(scripts = {"/test-data-teardown.sql"}, executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
    public void shouldGetAllTablesForAnOrganisation() {
        SchemaMetadata schemaMetadata = schemaMetadataRepository.getNewSchemaMetadata();
        // 16 base tables + 5 attendance/calendar passthrough tables (calendar, calendar_date_marker,
        // attendance_type, session, attendance_record)
        assertThat(schemaMetadata.getTableMetadata().size(), is(21));
    }

    @Test
    @Sql({"/test-data-teardown.sql", "/test-data.sql", "/consent-forms.sql"})
    @Sql(scripts = {"/test-data-teardown.sql"}, executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
    public void shouldLeaveConsentFormsOutOfReportingAndBuildEveryOtherTableAsBefore() {
        // Consent and ConsentWithdrawal forms (each with a repeatable question group) are mapped to a subject type.
        // Reporting must not stop, must build no table for either form or for their groups, and must build the
        // same 21 tables as without them.
        SchemaMetadata schemaMetadata = schemaMetadataRepository.getNewSchemaMetadata();

        assertThat(schemaMetadata.getTableMetadata().size(), is(21));
        List<String> formUuids = schemaMetadata.getTableMetadata().stream()
                .map(TableMetadata::getFormUuid).filter(java.util.Objects::nonNull).collect(Collectors.toList());
        assertThat(formUuids, not(hasItem("c0000000-0000-4000-8000-000000000001")));
        assertThat(formUuids, not(hasItem("c0000000-0000-4000-8000-000000000002")));
        assertThat(schemaMetadata.getTableMetadata().stream().anyMatch(t -> t.getName().toLowerCase().contains("consent")), is(false));
        assertThat(schemaMetadata.getTableMetadata().stream().anyMatch(t -> t.getName().toLowerCase().contains("witness")), is(false));
    }

    @Test
    @Sql({"/test-data-teardown.sql", "/test-data.sql", "/unknown-form-type.sql"})
    @Sql(scripts = {"/test-data-teardown.sql"}, executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
    public void shouldStillStopTheRunForAFormTypeItDoesNotKnow() {
        // Pins the loud failure chosen in 1710be0: only the two consent types are skipped, by name.
        // The enum lookup runs inside a JdbcTemplate row mapper, so Spring wraps the IllegalArgumentException.
        Exception thrown = assertThrows(Exception.class, () -> schemaMetadataRepository.getNewSchemaMetadata());
        Throwable cause = thrown;
        while (cause.getCause() != null && !(cause instanceof IllegalArgumentException)) cause = cause.getCause();
        assertInstanceOf(IllegalArgumentException.class, cause);
        assertTrue(cause.getMessage().contains("MadeUpFormType"), cause.getMessage());
    }

    @Test
    @Sql({"/test-data-teardown.sql", "/test-data.sql"})
    @Sql(scripts = {"/test-data-teardown.sql"}, executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
    public void shouldNotProduceDuplicateColumnsForQuestionGroupWithMultipleKeyValues() {
        // The "Question group" form element (40110) carries a multi-entry key_values array. Previously the
        // metadata query cross-joined every key_values entry, emitting each question-group child column once
        // per entry, which produced "column specified more than once" on CREATE TABLE.
        SchemaMetadata schemaMetadata = schemaMetadataRepository.getNewSchemaMetadata();
        schemaMetadata.getTableMetadata().forEach(table -> {
            List<String> columnNames = table.getColumns().stream().map(Column::getName).collect(Collectors.toList());
            assertThat("Duplicate columns in table " + table.getName() + ": " + columnNames,
                    columnNames.size(), is((int) columnNames.stream().distinct().count()));
        });

        TableMetadata personTable = schemaMetadata.getTableMetadata().stream()
                .filter(t -> t.getName().equals("person")).findFirst().get();
        assertThat(personTable.getColumns().stream().filter(c -> c.getName().equals("Question group Child 1")).count(), is(1L));
        assertThat(personTable.getColumns().stream().filter(c -> c.getName().equals("Question group Child 2")).count(), is(1L));
    }

    @Test
    @Sql({"/test-data-teardown.sql", "/test-data.sql"})
    @Sql(scripts = {"/test-data-teardown.sql"}, executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
    public void shouldExcludeRepeatableQuestionGroupChildrenWhenGroupElementHasMultipleKeyValues() {
        // The "Asset Info" repeatable question group (group form element 40114) carries multiple key_values
        // (repeatable=true plus cosmetic keys), mirroring the tanuh prod form. Before dcd9430 the metadata
        // query cross-joined every key_values entry and only dropped the repeatable=true one, so each child
        // column was both left in the parent encounter table and emitted once per remaining entry, failing
        // CREATE TABLE with "column specified more than once". Children of a repeatable QG must live ONLY in
        // their own RepeatableQuestionGroup table, never flattened into the parent.
        SchemaMetadata schemaMetadata = schemaMetadataRepository.getNewSchemaMetadata();

        schemaMetadata.getTableMetadata().forEach(table -> {
            List<String> columnNames = table.getColumns().stream().map(Column::getName).collect(Collectors.toList());
            assertThat("Duplicate columns in table " + table.getName() + ": " + columnNames,
                    columnNames.size(), is((int) columnNames.stream().distinct().count()));
        });

        TableMetadata rqgTable = schemaMetadata.getTableMetadata().stream()
                .filter(t -> t.getName().equals("person_general_encounter_asset_info")).findFirst().get();
        assertThat(rqgTable.getColumns().stream().filter(c -> c.getName().equals("Bitcoin")).count(), is(1L));
        assertThat(rqgTable.getColumns().stream().filter(c -> c.getName().equals("Exchange")).count(), is(1L));

        // Repeatable-QG children must not leak into any parent table as "<QG> <child>" columns.
        schemaMetadata.getTableMetadata().forEach(table -> {
            List<String> columnNames = table.getColumns().stream().map(Column::getName).collect(Collectors.toList());
            assertThat("Repeatable QG child leaked into table " + table.getName() + ": " + columnNames,
                    columnNames.stream().anyMatch(name -> name.equals("Asset Info Bitcoin") || name.equals("Asset Info Exchange")),
                    is(false));
        });
    }

    @Test
    @Sql({"/test-data-teardown.sql", "/test-data.sql"})
    @Sql(scripts = {"/test-data-teardown.sql"}, executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
    public void shouldGetDecisionConcepts() {
        SchemaMetadata schemaMetadata = schemaMetadataRepository.getNewSchemaMetadata();
        TableMetadata growthMonitoringEncounterTable = schemaMetadata.getTableMetadata().stream().filter(tableMetadata1 -> tableMetadata1.getName().equals("person_nutrition_growth_monitoring")).findFirst().get();
        List<ColumnMetadata> decisionColumns = growthMonitoringEncounterTable.getNonDefaultColumnMetadataList().stream().filter(c -> !c.getColumn().isSyncAttributeColumn()).collect(Collectors.toList());
        assertThat(decisionColumns.size(), is(1));
        ColumnMetadata decisionConceptColumn = decisionColumns.get(0);
        assertThat(decisionConceptColumn.getName(), is("Goat Color"));
    }

    @Test
    @Sql({"/test-data-teardown.sql", "/test-data.sql"})
    @Sql(scripts = {"/test-data-teardown.sql"}, executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
    public void shouldGetAddressTable() {
        SchemaMetadata schemaMetadata = schemaMetadataRepository.getNewSchemaMetadata();
        Optional<TableMetadata> addressTableOptional = schemaMetadata.getTableMetadata().stream().filter(tableMetadata1 -> tableMetadata1.getName().equals("address")).findFirst();

        assertThat(addressTableOptional.isPresent(), is(true));

        TableMetadata addressTable = addressTableOptional.get();
        assertThat(addressTable.getColumns().size(), is(17));
        assertThat(addressTable.getColumns().stream().anyMatch(column -> column.getName().equals("District")), is(true));
        assertThat(addressTable.getColumns().stream().anyMatch(column -> column.getName().equals("District id")), is(true));
        assertThat(addressTable.getColumns().stream().anyMatch(column -> column.getName().equals("Block")), is(true));
        assertThat(addressTable.getColumns().stream().anyMatch(column -> column.getName().equals("Block id")), is(true));
        assertThat(addressTable.getColumns().stream().anyMatch(column -> column.getName().equals("Gram Panchayat")), is(true));
        assertThat(addressTable.getColumns().stream().anyMatch(column -> column.getName().equals("Gram Panchayat id")), is(true));
        assertThat(addressTable.getColumns().stream().anyMatch(column -> column.getName().equals("gps_coordinates")), is(true));
        assertThat(addressTable.getColumns().stream().anyMatch(column -> column.getName().equals("Extra location info")), is(true));
    }

    @Test
    @Sql({"/test-data-teardown.sql", "/test-data.sql"})
    @Sql(scripts = {"/test-data-teardown.sql"}, executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
    public void shouldGetMediaTable() {
        SchemaMetadata schemaMetadata = schemaMetadataRepository.getNewSchemaMetadata();
        Optional<TableMetadata> mediaTable = schemaMetadata.getTableMetadata().stream().filter(tableMetadata1 -> tableMetadata1.getName().equals("media")).findFirst();

        assertThat(mediaTable.isPresent(), is(true));
    }

    @Test
    @Sql({"/test-data-teardown.sql", "/test-data.sql"})
    @Sql(scripts = {"/test-data-teardown.sql"}, executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
    public void shouldGetMediaAnalysisTable() {
        SchemaMetadata schemaMetadata = schemaMetadataRepository.getNewSchemaMetadata();
        Optional<TableMetadata> mediaAnalysis = schemaMetadata.getTableMetadata().stream().filter(tableMetadata1 -> tableMetadata1.getName().equals("media_analysis")).findFirst();

        assertThat(mediaAnalysis.isPresent(), is(true));
    }


    @Test
    @Sql({"/test-data-teardown.sql", "/test-data.sql"})
    @Sql(scripts = {"/test-data-teardown.sql"}, executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
    public void shouldGetSyncTelemetryTable() {
        SchemaMetadata schemaMetadata = schemaMetadataRepository.getNewSchemaMetadata();
        Optional<TableMetadata> syncTelemetryTable = schemaMetadata.getTableMetadata().stream().filter(tableMetadata1 -> tableMetadata1.getName().equals("sync_telemetry")).findFirst();

        assertThat(syncTelemetryTable.isPresent(), is(true));
    }

    @Test
    @Sql({"/test-data-teardown.sql", "/test-data.sql"})
    @Sql(scripts = {"/test-data-teardown.sql"}, executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
    public void shouldGetUserTable() {
        SchemaMetadata schemaMetadata = schemaMetadataRepository.getNewSchemaMetadata();
        Optional<TableMetadata> userTable = schemaMetadata.getTableMetadata().stream().filter(tableMetadata1 -> tableMetadata1.getName().equals("users")).findFirst();

        assertThat(userTable.isPresent(), is(true));
    }

    @Test
    @Sql({"/test-data-teardown.sql", "/test-data.sql"})
    @Sql(scripts = {"/test-data-teardown.sql"}, executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
    public void shouldNotHaveAnySchemaDiffsIfSchemaMetadataHasBeenSavedOnce() {
        SchemaMetadata schemaMetadata = schemaMetadataRepository.getNewSchemaMetadata();
        schemaMetadataRepository.save(schemaMetadata);
        List<Diff> changes = schemaMetadata.findChanges(schemaMetadataRepository.getNewSchemaMetadata());
        assertThat(changes.size(), is(0));
    }

    @Test
    @Sql({"/test-data-teardown.sql", "/test-data.sql", "/with-metadata.sql"})
    @Sql(scripts = {"/test-data-teardown.sql"}, executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
    public void shouldGetIndexMetadataWhenItExists() {
        SchemaMetadata schemaMetadata = schemaMetadataRepository.getExistingSchemaMetadata();

        List<IndexMetadata> personTableIndexMetadata = schemaMetadata.getTableMetadata().stream().filter(tableMetadata -> tableMetadata.getName().equals("person")).findFirst().get().getIndexMetadataList();
        assertThat(personTableIndexMetadata, hasSize(2));
        assertThat(personTableIndexMetadata, hasItem(hasProperty("name", equalTo("orgc_12344_idx"))));
        IndexMetadata idIndex = personTableIndexMetadata.stream().filter(indexMetadata -> indexMetadata.getName().equals("orgc_12344_idx")).findFirst().get();
        assertThat(idIndex.matches(new IndexMetadata(new ColumnMetadata(new Column("id", Column.Type.numeric), null, null, null, false))), equalTo(true));
    }

    @Test
    @Sql({"/test-data-teardown.sql", "/test-data.sql"})
    @Sql(scripts = {"/test-data-teardown.sql"}, executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
    public void shouldGetIndicesWhenGettingNewSchemaMetadata() {
        SchemaMetadata schemaMetadata = schemaMetadataRepository.getNewSchemaMetadata();
        List<IndexMetadata> personTableIndexMetadata = schemaMetadata.getTableMetadata().stream().filter(tableMetadata -> tableMetadata.getName().equals("person")).findFirst().get().getIndexMetadataList();
        assertThat(personTableIndexMetadata, hasSize(9));
    }
}
