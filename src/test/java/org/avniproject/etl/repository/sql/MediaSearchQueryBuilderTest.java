package org.avniproject.etl.repository.sql;

import org.avniproject.etl.builder.OrganisationIdentityBuilder;
import org.avniproject.etl.domain.OrgIdentityContextHolder;
import org.avniproject.etl.domain.metadata.ColumnMetadata;
import org.avniproject.etl.dto.AddressRequest;
import org.avniproject.etl.dto.ConceptDTO;
import org.avniproject.etl.dto.ConceptFilterSearch;
import org.avniproject.etl.dto.MediaSearchRequest;
import org.avniproject.etl.dto.SyncValue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.SqlParameterValue;

import java.util.*;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;

public class MediaSearchQueryBuilderTest {

    @BeforeEach
    public void setup() {
        OrgIdentityContextHolder.setContext(new OrganisationIdentityBuilder().withSchemaName("schema").build());
    }

    @Test
    public void shouldCreateDefaultOffsetAndLimit() {
        Query query = new MediaSearchQueryBuilder().build();
        assertThat(query.parameters(), hasEntry("offset", 0));
        assertThat(query.parameters(), hasEntry("limit", 10));
    }

    @Test
    public void shouldAddOffsetAndLimitIfProvided() {
        Query query = new MediaSearchQueryBuilder().withPage(new Page(2, 10)).build();
        assertThat(query.parameters(), hasEntry("offset", 20));
        assertThat(query.parameters(), hasEntry("limit", 10));
    }

    @Test
    public void shouldAddQueryConditionAndParameterWhenSubjectTypeNamesProvided() {
        MediaSearchRequest mediaSearchRequest = new MediaSearchRequest();
        mediaSearchRequest.setSubjectTypeNames(Arrays.asList("person"));

        Query query = new MediaSearchQueryBuilder().withMediaSearchRequest(mediaSearchRequest).build();
        System.out.println(query.sql());

        assertThat("Query should have filter condition", query.sql(), containsString("and media.subject_type_name in (:subjectTypeNames)"));
        assertThat("Query should have not have missing filter conditions", query.sql(), not(containsString(":programNames")));

        assertThat("Query condition should contain SubjectTypeName parameter", query.parameters(), hasKey("subjectTypeNames"));
        assertThat("Query condition should contain SubjectTypeName parameter", (List<String>) query.parameters().get("subjectTypeNames"), contains("person"));
    }

    @Test
    public void shouldNotAddParametersForEmptyArrays() {
        MediaSearchRequest mediaSearchRequest = new MediaSearchRequest();
        mediaSearchRequest.setProgramNames(new ArrayList<>());

        mediaSearchRequest.setProgramNames(Arrays.asList("new Program"));
        Query query = new MediaSearchQueryBuilder().withMediaSearchRequest(mediaSearchRequest).build();
        assertThat("Query should have filter condition", query.sql(), containsString("and media.program_name in (:programNames)"));
        assertThat("Query condition should not contain parameter", query.parameters(), hasKey("programNames"));

        mediaSearchRequest.setProgramNames(Collections.emptyList());
        query = new MediaSearchQueryBuilder().withMediaSearchRequest(mediaSearchRequest).build();
        assertThat("Query should not have filter condition for empty list", query.sql(), not(containsString("and media.program_name in (:programNames)")));
        assertThat("Query condition should not contain parameter for empty list", query.parameters(), not(hasKey("programNames")));
    }

    @Test
    public void shouldWorkWellForSyncParameters() {
        MediaSearchRequest mediaSearchRequest = new MediaSearchRequest();
        SyncValue syncValue1 = new SyncValue("a", List.of("b"));
        SyncValue syncValue2 = new SyncValue("c", List.of("d"));
        mediaSearchRequest.setSyncValues(Arrays.asList(syncValue1, syncValue2));

        Query query = new MediaSearchQueryBuilder().withMediaSearchRequest(mediaSearchRequest).build();
        System.out.println(query.sql());
    }

    @Test
    public void shouldWorkWellForAddresses() {
        MediaSearchRequest mediaSearchRequest = new MediaSearchRequest();
        AddressRequest address = new AddressRequest();
        address.setAddressLevelType("District");
        address.setAddressLevelIds(List.of(1, 2, 3));
        mediaSearchRequest.setAddresses(List.of(address));

        Query query = new MediaSearchQueryBuilder().withMediaSearchRequest(mediaSearchRequest).build();
        assertThat(query.sql(), containsString("address.\"District id\" in (:addressLevelIds_0)"));
        assertThat(query.parameters(), hasKey("addressLevelIds_0"));
        List<Integer> addressLevelParameter = (List<Integer>) query.parameters().get("addressLevelIds_0");
        assertThat(addressLevelParameter, is(iterableWithSize(3)));
        assertThat(addressLevelParameter, contains(1, 2, 3));
    }

    @Test
    public void shouldHandleFromDate() {
        MediaSearchRequest mediaSearchRequest = new MediaSearchRequest();
        Date fromDate = new Date();
        mediaSearchRequest.setFromDate(fromDate);

        Query query = new MediaSearchQueryBuilder().withMediaSearchRequest(mediaSearchRequest).build();
        assertThat(query.sql(), containsString("and media.created_date_time >= :fromDate"));
        assertThat(query.parameters(), hasEntry("fromDate", fromDate));
    }

    @Test
    public void shouldHandleImageConcepts() {
        MediaSearchRequest mediaSearchRequest = new MediaSearchRequest();
        List<ConceptDTO> imageConcepts = new ArrayList<>();
        imageConcepts.add(new ConceptDTO(ColumnMetadata.ConceptType.Image,"fa171bc5-81b9-4842-8014-b3449f069889", "Image - Farmland"));
        mediaSearchRequest.setImageConcepts(imageConcepts);
        List<String> imageConceptsStringList = Arrays.asList("Image - Farmland");

        Query query = new MediaSearchQueryBuilder().withMediaSearchRequest(mediaSearchRequest).build();
        assertThat(query.sql(), containsString("and media.concept_name in (:imageConcepts)"));
        assertThat(query.parameters(), hasEntry("imageConcepts", imageConceptsStringList));
    }

    private static final String QUOTED = "x' OR '1'='1";

    @Test
    public void subjectNameWordsAreParameters() {
        MediaSearchRequest request = new MediaSearchRequest();
        request.setSubjectName("Asha O'Brien");

        for (Query query : bothQueries(new MediaSearchQueryBuilder().withMediaSearchRequest(request))) {
            assertThat(query.sql(), not(containsString("Brien")));
            assertThat(query.sql(), containsString("media.subject_last_name ilike :subjectNameToken_1"));
            assertThat(query.parameters(), hasEntry("subjectNameToken_0", "%Asha%"));
            assertThat(query.parameters(), hasEntry("subjectNameToken_1", "%O'Brien%"));
        }
    }

    @Test
    public void textFilterValuesAreParameters() {
        for (Query query : bothQueries(withFilters(textFilter("notes", "red", QUOTED)))) {
            assertThat(query.sql(), not(containsString("x'")));
            assertThat(query.sql(), containsString("ILIKE :conceptText_0_0"));
            assertThat(query.sql(), containsString("ILIKE :conceptText_0_1"));
            assertThat(boundValue(query, "conceptText_0_0"), is("%red%"));
            assertThat(boundValue(query, "conceptText_0_1"), is("%" + QUOTED + "%"));
        }
    }

    @Test
    public void codedFilterValuesAreParameters() {
        for (Query query : bothQueries(withFilters(codedFilter("colour", "red", QUOTED)))) {
            assertThat(query.sql(), not(containsString("x'")));
            assertThat(query.sql(), containsString("IN (:conceptValues_0)"));
            assertThat(boundValue(query, "conceptValues_0"), is(List.of("red", QUOTED)));
        }
    }

    @Test
    public void rangeEndsAreParameters() {
        for (Query query : bothQueries(withFilters(rangeFilter("weight", null, QUOTED)))) {
            assertThat(query.sql(), not(containsString("x'")));
            assertThat(query.sql(), containsString("BETWEEN :conceptFrom_0 AND :conceptTo_0"));
            assertThat(boundValue(query, "conceptFrom_0"), is(""));
            assertThat(boundValue(query, "conceptTo_0"), is(QUOTED));
        }
    }

    @Test
    public void filtersOnTheSameTableHaveTheirOwnParameters() {
        for (Query query : bothQueries(withFilters(textFilter("notes", "red"), textFilter("remarks", "blue")))) {
            assertThat(boundValue(query, "conceptText_0_0"), is("%red%"));
            assertThat(boundValue(query, "conceptText_1_0"), is("%blue%"));
        }
    }

    private static List<Query> bothQueries(MediaSearchQueryBuilder builder) {
        return List.of(builder.build(), builder.buildCountQuery());
    }

    private static MediaSearchQueryBuilder withFilters(ConceptFilterSearch... filters) {
        return new MediaSearchQueryBuilder().withSearchConceptFilters(Arrays.asList(filters));
    }

    private static ConceptFilterSearch textFilter(String column, String... values) {
        return new ConceptFilterSearch("visit", column, Arrays.asList(values), null, null, false, false);
    }

    private static ConceptFilterSearch codedFilter(String column, String... values) {
        return new ConceptFilterSearch("visit", column, Arrays.asList(values), null, null, false, true);
    }

    private static ConceptFilterSearch rangeFilter(String column, String from, String to) {
        return new ConceptFilterSearch("visit", column, null, from, to, false, true);
    }

    private static Object boundValue(Query query, String name) {
        return ((SqlParameterValue) query.parameters().get(name)).getValue();
    }
}
