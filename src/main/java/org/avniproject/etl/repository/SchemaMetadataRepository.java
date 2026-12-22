package org.avniproject.etl.repository;

import org.avniproject.etl.domain.OrgIdentityContextHolder;
import org.avniproject.etl.domain.metadata.Column;
import org.avniproject.etl.domain.metadata.ColumnMetadata;
import org.avniproject.etl.domain.metadata.SchemaMetadata;
import org.avniproject.etl.domain.metadata.TableMetadata;
import org.avniproject.etl.domain.metadata.diff.Diff;
import org.avniproject.etl.repository.rowMappers.*;
import org.avniproject.etl.repository.rowMappers.tableMappers.AddressTable;
import org.avniproject.etl.repository.rowMappers.tableMappers.ChecklistTable;
import org.apache.log4j.Logger;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static java.lang.String.format;
import static org.avniproject.etl.repository.JdbcContextWrapper.runInOrgContext;
import static org.avniproject.etl.repository.rowMappers.tableMappers.CommonColumns.LastModifiedDateTimeColumn;
import static org.avniproject.etl.repository.sql.SqlFile.readSqlFile;

@Repository
public class SchemaMetadataRepository {
    private static final Logger logger = Logger.getLogger(SchemaMetadataRepository.class);
    private static final String PLACEHOLDER_CONCEPT_UUID = "b4e5a662-97bf-4846-b9b7-9baeab4d89c4";
    private final JdbcTemplate jdbcTemplate;
    private final TableMetadataRepository tableMetadataRepository;

    @Autowired
    public SchemaMetadataRepository(JdbcTemplate jdbcTemplate, TableMetadataRepository tableMetadataRepository) {
        this.jdbcTemplate = jdbcTemplate;
        this.tableMetadataRepository = tableMetadataRepository;
    }

    @Transactional(readOnly = true)
    public SchemaMetadata getNewSchemaMetadata() {
        List<TableMetadata> tables = new ArrayList<>(getFormTables());
        tables.add(getAddressTable());
        tables.add(MediaTableMetadataBuilder.build());
        tables.add(MediaAnalysisTableMetadataBuilder.build());
        tables.add(SyncTelemetryTableMetadataBuilder.build());
        tables.add(UserTableMetadataBuilder.build());
        tables.add(CalendarTableMetadataBuilder.build());
        tables.add(CalendarDateMarkerTableMetadataBuilder.build());
        tables.add(AttendanceTypeTableMetadataBuilder.build());
        tables.add(SessionTableMetadataBuilder.build());
        tables.add(AttendanceRecordTableMetadataBuilder.build());
        tables.addAll(getGroupSubjectTables());

        tables.addAll(getRepeatableQuestionGroupTables());
        //tables.addAll(getChecklistTables());
        if (OrgIdentityContextHolder.getOrganisationIdentity().hasFeedLogin()) {
            indexLastModifiedDateTime(tables);
        }
        return new SchemaMetadata(tables);
    }

    /**
     * The data feed looks up recent changes by this column. It is not marked as indexed in CommonColumns, because that would index it for every organisation.
     */
    private void indexLastModifiedDateTime(List<TableMetadata> tables) {
        tables.stream()
                .filter(table -> table.hasColumn(LastModifiedDateTimeColumn.getName()))
                .forEach(table -> table.addIndexMetadata(LastModifiedDateTimeColumn));
    }

    private TableMetadata getAddressTable() {
        String locationPropertiesSql = "select (case when c.data_type = 'Coded' then fe.type else c.data_type end) as element_type,\n" +
                "       c.id                                                                   concept_id,\n" +
                "       c.uuid                                                                 concept_uuid,\n" +
                "       c.name                                                                 concept_name\n" +
                "from form f\n" +
                "         join form_element_group feg on f.id = feg.form_id\n" +
                "         join form_element fe on feg.id = fe.form_element_group_id and fe.is_voided = false\n" +
                "         join concept c on fe.concept_id = c.id\n" +
                "where f.form_type = 'Location'\n" +
                "  and f.is_voided = false";
        List<Map<String, Object>> addressLevelTypes = runInOrgContext(() -> jdbcTemplate.queryForList("select name from address_level_type where not is_voided and organisation_id = (select id from organisation where db_user = current_user);"), jdbcTemplate);
        List<Map<String, Object>> locationProperties = runInOrgContext(() -> jdbcTemplate.queryForList(locationPropertiesSql), jdbcTemplate);
        AddressTable addressTable = new AddressTable(addressLevelTypes, locationProperties);
        TableMetadata tableMetadata = new TableMetadata();
        tableMetadata.setName(addressTable.name(null));
        tableMetadata.setType(TableMetadata.Type.Address);
        tableMetadata.setColumnMetadataList(addressTable.columnMetadata());
        addressTable.columns().stream().filter(Column::isIndexed).forEach(tableMetadata::addIndexMetadata);
        return tableMetadata;
    }

    private List<TableMetadata> getRepeatableQuestionGroupTables() {
        return getTableMetadataForForm(repeatableQuestionGroupsSql());
    }

    static String repeatableQuestionGroupsSql() {
        String sqlFormat = readSqlFile("repeatableQG/repeatableQuestionGroups.sql");
        return format(sqlFormat, PLACEHOLDER_CONCEPT_UUID, TableMetadata.UNREPORTED_FORM_TYPES_SQL);
    }

    private List<TableMetadata> getFormTables() {
        String sql = formTablesSql();
        List<TableMetadata> tables = getTableMetadataForForm(sql);
        tables.addAll(getPlaceholderSubjectTables());
        tables.forEach(this::addDecisionConceptColumns);
        tables.stream().filter(t -> !t.isSubjectTable()).forEach(this::addSyncAttributeColumns);
        return tables;
    }

    static String formTablesSql() {
        return format("""
                    select fm.uuid                                                           form_mapping_uuid,
                           f.uuid                                                                 form_uuid,
                           ost.name                                                               subject_type_name,
                           st.uuid                                                                subject_type_uuid,
                           st.type                                                                subject_type_type,
                           st.allow_middle_name                                                   subject_type_allow_middle_name,
                           f.form_type                                                            table_type,
                           p.uuid                                                                 program_uuid,
                           op.name                                                                program_name,
                           et.uuid                                                                encounter_type_uuid,
                           oet.name                                                               encounter_type_name,
                           fm.enable_approval                                                     enable_approval,
                           c.name                                                                 concept_name,
                           gc.name                                                                parent_concept_name,
                           c.id                                                                   concept_id,
                           gc.id                                                                  parent_concept_id,
                           c.uuid                                                                 concept_uuid,
                           gc.uuid                                                                parent_concept_uuid,
                           c.is_voided                                                            concept_voided,
                           (case when c.data_type = 'Coded' then fe.type else c.data_type end) as element_type,
                           (case when gc.data_type = 'Coded' then gfe.type else gc.data_type end) as parent_element_type
                    from form_mapping fm
                             inner join form f on fm.form_id = f.id
                             left outer join form_element_group feg on f.id = feg.form_id
                             left outer join form_element fe on feg.id = fe.form_element_group_id and fe.is_voided is false
                             left outer join form_element gfe on gfe.id = fe.group_id and gfe.is_voided is false
                             left outer join concept c on fe.concept_id = c.id and c.data_type <> 'QuestionGroup' and c.uuid <> '%s'
                             left outer join concept gc on gfe.concept_id = gc.id
                             inner join subject_type st on fm.subject_type_id = st.id
                             inner join operational_subject_type ost on st.id = ost.subject_type_id
                             left outer join program p on fm.entity_id = p.id
                             left outer join operational_program op on p.id = op.program_id
                             left outer join encounter_type et on fm.observations_type_entity_id = et.id
                             left outer join operational_encounter_type oet on et.id = oet.encounter_type_id
                             left outer join non_applicable_form_element nafe on fe.id = nafe.form_element_id
                    where fm.is_voided is false
                     and (p.id is null or op.id is not null) and (et.id is null or oet.id is not null)
                     and not exists (select 1 from jsonb_array_elements(gfe.key_values) kv where kv ->> 'key' = 'repeatable' and kv ->> 'value' = 'true')
                     and nafe.id is null
                     and f.form_type not in %s;
                """, PLACEHOLDER_CONCEPT_UUID, TableMetadata.UNREPORTED_FORM_TYPES_SQL);
    }

    /**
     * Creates placeholder subject tables for User subject types that don't have IndividualProfile form mappings
     * This ensures that User subject tables exist for linking even when no registration form is defined
     */
    private List<TableMetadata> getPlaceholderSubjectTables() {
        // Find User subject types that don't have IndividualProfile form mappings
        String findMissingUserSubjectTypesSql = """
            select distinct ost.name as subject_type_name, st.uuid as subject_type_uuid, st.type as subject_type_type
            from operational_subject_type ost
            inner join subject_type st on ost.subject_type_id = st.id
            where st.type = 'User'
            and st.is_voided is false
            and st.id not in (
                select distinct fm.subject_type_id
                from form_mapping fm
                inner join form f on fm.form_id = f.id
                where fm.is_voided is false
                and f.form_type = 'IndividualProfile'
            )
        """;

        try {
            List<Map<String, Object>> missingUserSubjectTypes = runInOrgContext(() -> jdbcTemplate.queryForList(findMissingUserSubjectTypesSql), jdbcTemplate);

            List<TableMetadata> tables = missingUserSubjectTypes.stream().map(subjectType -> {
                TableMetadata tableMetadata = new TableMetadata();
                String tableName = new TableNameGenerator().generateName(
                    List.of((String) subjectType.get("subject_type_name")),
                    "IndividualProfile",
                    null
                );
                tableMetadata.setName(tableName);
                tableMetadata.setType(TableMetadata.Type.valueOf((String) subjectType.get("subject_type_type")));
                tableMetadata.setSubjectTypeUuid((String) subjectType.get("subject_type_uuid"));

                // Add standard subject table columns with user_id for linking
                tableMetadata.addColumnMetadata(List.of(
                    new ColumnMetadata(new Column("id", Column.Type.integer, Column.ColumnType.index), null, null, null, false),
                    new ColumnMetadata(new Column("uuid", Column.Type.text, Column.ColumnType.index), null, null, null, false),
                    new ColumnMetadata(new Column("user_id", Column.Type.integer, Column.ColumnType.index), null, null, null, false),
                    new ColumnMetadata(new Column("first_name", Column.Type.text), null, null, null, false),
                    new ColumnMetadata(new Column("last_name", Column.Type.text), null, null, null, false),
                    new ColumnMetadata(new Column("address_id", Column.Type.integer, Column.ColumnType.index), null, null, null, false),
                    new ColumnMetadata(new Column("created_by_id", Column.Type.integer), null, null, null, false),
                    new ColumnMetadata(new Column("last_modified_by_id", Column.Type.integer), null, null, null, false),
                    new ColumnMetadata(new Column("created_date_time", Column.Type.timestamp), null, null, null, false),
                    new ColumnMetadata(new Column("last_modified_date_time", Column.Type.timestamp), null, null, null, false),
                    new ColumnMetadata(new Column("organisation_id", Column.Type.integer), null, null, null, false),
                    new ColumnMetadata(new Column("is_voided", Column.Type.bool), null, null, null, false)
                ));

                return tableMetadata;
            }).collect(Collectors.toList());

            return tables;

        } catch (Exception e) {
            logger.error("Failed to get placeholder subject tables: " + e.getMessage(), e);
            return List.of();
        }
    }

    private List<TableMetadata> getChecklistTables() {
        String sql = readSqlFile("checklist/checklistMetadata.sql");
        List<Map<String, Object>> checklistTypes = runInOrgContext(() -> jdbcTemplate.queryForList(sql), jdbcTemplate);
        ChecklistTable checklistTable = new ChecklistTable(checklistTypes);

        Map<String, Object> tableDetails = checklistTypes.get(0);

        return checklistTypes.stream().map(x -> {
            TableMetadata tableMetadata = new TableMetadata();
            tableMetadata.setName(checklistTable.name(tableDetails));
            tableMetadata.setType(TableMetadata.Type.Checklist);
            return tableMetadata;
        }).collect(Collectors.toList());
    }

    private List<TableMetadata> getTableMetadataForForm(String sql) {
        List<Map<String, Object>> maps = runInOrgContext(() -> jdbcTemplate.queryForList(sql), jdbcTemplate);
        Map<Object, List<Map<String, Object>>> tableMaps = maps.stream().collect(Collectors.groupingBy(stringObjectMap -> {
            String formMappingUUID = stringObjectMap.get("form_mapping_uuid").toString();
            Object rqgConceptUUID = stringObjectMap.get("repeatable_question_group_concept_uuid");
            return rqgConceptUUID == null ? formMappingUUID : formMappingUUID + rqgConceptUUID;
        }));
        return tableMaps.values().stream().map(mapList -> new TableMetadataMapper().create(mapList)).collect(Collectors.toList());
    }

    private void addDecisionConceptColumns(TableMetadata tableMetadata) {
        String sql = """
                select c.id                                                                      as concept_id,
                c.uuid                                                                    as concept_uuid,
                   c.name                                                                    as concept_name,
                    c.is_voided as concept_voided,
                   (case when c.data_type = 'Coded' then 'MultiSelect' else c.data_type end) as element_type
                from decision_concept dc
                         inner join concept c on dc.concept_id = c.id
                         inner join form f on f.id = dc.form_id
                where f.uuid = ?;""";

        List<Map<String, Object>> concepts = runInOrgContext(() -> jdbcTemplate.queryForList(sql, tableMetadata.getFormUuid()), jdbcTemplate);

        tableMetadata.addColumnMetadata(
                new ArrayList<>(concepts
                        .stream()
                        .map(column -> new ColumnMetadataMapper().create(column))
                        .collect(Collectors.toMap(
                                ColumnMetadata::getName,
                                obj -> obj,
                                (first, second) -> first
                        )).values()));
    }

    private void addSyncAttributeColumns(TableMetadata tableMetadata) {
        List<Map<String, Object>> syncRegistrationConcept1 = runInOrgContext(() -> jdbcTemplate.queryForList(getSyncAttributeSql("sync_registration_concept_1")), jdbcTemplate);
        List<Map<String, Object>> syncRegistrationConcept2 = runInOrgContext(() -> jdbcTemplate.queryForList(getSyncAttributeSql("sync_registration_concept_2")), jdbcTemplate);
        addSyncAttribute(tableMetadata, syncRegistrationConcept1, Column.ColumnType.syncAttribute1);
        addSyncAttribute(tableMetadata, syncRegistrationConcept2, Column.ColumnType.syncAttribute2);
    }

    private void addSyncAttribute(TableMetadata tableMetadata, List<Map<String, Object>> syncRegistrationConcept, Column.ColumnType columnType) {
        tableMetadata.addColumnMetadata(
                new ArrayList<>(syncRegistrationConcept
                        .stream()
                        .map(column -> new ColumnMetadataMapper().createSyncColumnMetadata(column, columnType))
                        .collect(Collectors.toMap(
                                ColumnMetadata::getName,
                                obj -> obj,
                                (first, second) -> first
                        )).values()));
    }

    private List<TableMetadata> getGroupSubjectTables() {
        String sql = format("select\n" +
                "    st.uuid                                                                group_subject_type_uuid,\n" +
                "    ost.name                                                               group_subject_type_name,\n" +
                "    gr.role                                                                                as role,\n" +
                "    mst.uuid                                                              member_subject_type_uuid,\n" +
                "    most.name                                                             member_subject_type_name,\n" +
                "    CASE\n" +
                "        WHEN (st.type = 'Group') THEN 'GroupToMember'\n" +
                "        ELSE 'HouseholdToMember'\n" +
                "    END AS table_type\n" +
                "from form_mapping fm\n" +
                "         inner join form f on fm.form_id = f.id\n" +
                "         inner join subject_type st on fm.subject_type_id = st.id\n" +
                "         inner join operational_subject_type ost on st.id = ost.subject_type_id\n" +
                "         inner join group_role gr on gr.group_subject_type_id = st.id\n" +
                "         inner join subject_type mst on gr.member_subject_type_id = mst.id\n" +
                "         inner join operational_subject_type most on mst.id = most.subject_type_id\n" +
                "where fm.is_voided is false and f.form_type = 'IndividualProfile' and st.type in ('Group','Household');");

        List<Map<String, Object>> maps = runInOrgContext(() -> jdbcTemplate.queryForList(sql), jdbcTemplate);
        Map<Object, List<Map<String, Object>>> tableMaps = maps.stream().collect(Collectors.groupingBy(stringObjectMap ->
                stringObjectMap.get("group_subject_type_uuid").toString() + stringObjectMap.get("member_subject_type_uuid").toString()));
        List<TableMetadata> tables = tableMaps.values().stream().map(mapList -> new TableMetadataMapper().create(mapList)).collect(Collectors.toList());
        tables.stream().filter(t -> t.getType().equals(TableMetadata.Type.HouseholdToMember)).forEach(this::addHeadOfHouseholdColumns);
        return tables;
    }

    private void addHeadOfHouseholdColumns(TableMetadata tableMetadata) {
        ColumnMetadata headOfHouseholdIDColumnMetadata = new ColumnMetadata(new Column("Head of household ID",
                Column.Type.integer, Column.ColumnType.index), null, null, null, false);
        tableMetadata.addColumnMetadata(List.of(headOfHouseholdIDColumnMetadata));
    }

    private String getSyncAttributeSql(String columnName) {
        return format("select c.id                                                             concept_id,\n" +
                "       c.name                                                                 concept_name,\n" +
                "       c.uuid                                                                 concept_uuid,\n" +
                "       (case when c.data_type = 'Coded' then fe.type else c.data_type end) as element_type\n" +
                "from form_mapping fm\n" +
                "         join subject_type st on fm.subject_type_id = st.id\n" +
                "         join form f on f.id = fm.form_id\n" +
                "         join form_element_group feg on feg.form_id = f.id and feg.is_voided = false\n" +
                "         join form_element fe on fe.form_element_group_id = feg.id and fe.is_voided = false\n" +
                "         join concept c on c.uuid = st.%s and c.id = fe.concept_id\n" +
                "where c.id notnull\n" +
                "  and fm.is_voided = false\n" +
                "  and f.form_type = 'IndividualProfile'", columnName);
    }

    @Transactional(readOnly = true)
    public SchemaMetadata getExistingSchemaMetadata() {
        String getTablesAndColumnsSql = format(
                "select tm.id                table_id,\n" +
                        "       tm.type                                 table_type,\n" +
                        "       tm.name                                 table_name,\n" +
                        "       tm.form_uuid                            form_uuid,\n" +
                        "       tm.encounter_type_uuid                  encounter_type_uuid,\n" +
                        "       tm.program_uuid                         program_uuid,\n" +
                        "       tm.subject_type_uuid                    subject_type_uuid,\n" +
                        "       tm.group_subject_type_uuid              group_subject_type_uuid,\n" +
                        "       tm.member_subject_type_uuid             member_subject_type_uuid,\n" +
                        "       cm.id                                   column_id,\n" +
                        "       cm.type                                 column_type,\n" +
                        "       cm.concept_type                         concept_type,\n" +
                        "       cm.concept_id                           concept_id,\n" +
                        "       cm.name                                 concept_name,\n" +
                        "       cm.concept_uuid                         concept_uuid,\n" +
                        "       cm.parent_concept_uuid                  parent_concept_uuid,\n" +
                        "       cm.concept_voided                       concept_voided,\n" +
                        "       tm.repeatable_question_group_concept_uuid                  repeatable_question_group_concept_uuid\n" +
                        "from table_metadata tm\n" +
                        "         left outer join column_metadata cm on tm.id = cm.table_id\n" +
                        "     where tm.schema_name = '%s';", OrgIdentityContextHolder.getDbSchema());

        String getIndicesSql = format(
                "select tm.id                  table_id,\n" +
                        "       tm.type                table_type,\n" +
                        "       tm.name                table_name,\n" +
                        "       im.id                  index_id,\n" +
                        "       im.name                index_name,\n" +
                        "       tm.form_uuid           form_uuid,\n" +
                        "       tm.encounter_type_uuid encounter_type_uuid,\n" +
                        "       tm.program_uuid        program_uuid,\n" +
                        "       tm.subject_type_uuid   subject_type_uuid,\n" +
                        "       cm.id                  column_id,\n" +
                        "       cm.type                column_type,\n" +
                        "       cm.concept_type        concept_type,\n" +
                        "       cm.concept_id          concept_id,\n" +
                        "       cm.name                concept_name,\n" +
                        "       cm.concept_uuid        concept_uuid,\n" +
                        "       cm.parent_concept_uuid parent_concept_uuid,\n" +
                        "       cm.concept_voided concept_voided,\n" +
                        "       tm.repeatable_question_group_concept_uuid                  repeatable_question_group_concept_uuid\n" +
                        "from table_metadata tm\n" +
                        "         inner join index_metadata im on tm.id = im.table_metadata_id\n" +
                        "         inner join column_metadata cm on im.column_id = cm.id\n" +
                        "where tm.schema_name = '%s';", OrgIdentityContextHolder.getDbSchema());

        List<Map<String, Object>> tableAndColumnMaps = jdbcTemplate.queryForList(getTablesAndColumnsSql);
        List<Map<String, Object>> indexMaps = jdbcTemplate.queryForList(getIndicesSql);
        Map<Object, List<Map<String, Object>>> tableMaps = tableAndColumnMaps.stream().collect(Collectors.groupingBy(stringObjectMap -> stringObjectMap.get("table_id")));
        Map<Object, List<Map<String, Object>>> indices = indexMaps.stream().collect(Collectors.groupingBy(stringObjectMap -> stringObjectMap.get("table_id")));
        List<TableMetadata> tables = tableMaps.entrySet().stream().map(table -> new TableMetadataMapper().createFromExistingSchemaMetaData(table.getValue(), indices.getOrDefault(table.getKey(), new ArrayList<>()))).collect(Collectors.toList());
        return new SchemaMetadata(tables);
    }

    public void applyChanges(List<Diff> changes) {
        changes.forEach(change -> jdbcTemplate.execute(change.getSql()));
    }

    public void save(SchemaMetadata schemaMetadata) {
        schemaMetadata.setTableMetadata(
                schemaMetadata.getOrderedTableMetadata()
                        .stream()
                        .map(tableMetadataRepository::save)
                        .collect(Collectors.toList()));
    }
}
