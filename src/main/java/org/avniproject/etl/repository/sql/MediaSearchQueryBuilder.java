package org.avniproject.etl.repository.sql;

import org.apache.log4j.Logger;
import org.avniproject.etl.domain.OrgIdentityContextHolder;
import org.avniproject.etl.dto.*;
import org.springframework.jdbc.core.SqlParameterValue;
import org.springframework.util.CollectionUtils;
import org.stringtemplate.v4.ST;

import java.sql.Types;
import java.util.*;
import java.util.stream.Collectors;

import static org.avniproject.etl.repository.sql.SqlFile.readFile;

public class MediaSearchQueryBuilder {
    private final ST searchTemplate;
    private final ST countTemplate;
    private final Map<String, Object> parameters = new HashMap<>();
    private final static String searchSqlTemplate = readFile("/sql/api/searchMedia.sql.st");
    private final static String countSqlTemplate = readFile("/sql/api/countMedia.sql.st");
    private static final Logger logger = Logger.getLogger(MediaSearchQueryBuilder.class);

    public MediaSearchQueryBuilder() {
        this.searchTemplate = SqlTemplate.of(searchSqlTemplate);
        this.countTemplate = SqlTemplate.of(countSqlTemplate);
        addDefaultParameters();
    }

    public MediaSearchQueryBuilder withMediaSearchRequest(MediaSearchRequest request) {
        searchTemplate.add("request", request);
        countTemplate.add("request", request);
        addParameters(request);
        return this;
    }

    public MediaSearchQueryBuilder withSearchConceptFilters(List<ConceptFilterSearch> conceptFilters) {
        logger.debug("Building with searchConceptFilters:" + conceptFilters);
        if (conceptFilters != null && !conceptFilters.isEmpty()) {
            for (int i = 0; i < conceptFilters.size(); i++) {
                ConceptFilterSearch filter = conceptFilters.get(i);
                if (filter.getAliasIndex() == 0 && i > 0) {
                    filter.setAliasIndex(i);
                }
                addParameters(filter);
            }
            searchTemplate.add("joinTablesAndColumns", conceptFilters);
            countTemplate.add("joinTablesAndColumns", conceptFilters);
        }
        return this;
    }

    private void addParameters(MediaSearchRequest request) {
        addParameter("subjectTypeNames", request.getSubjectTypeNames());
        addParameter("programNames", request.getProgramNames());
        addParameter("encounterTypeNames", request.getEncounterTypeNames());
        addParameter("imageConcepts", getConceptNames(request.getImageConcepts()));
        addParameter("fromDate", request.getFromDate());
        addParameter("toDate", request.getToDate());
        if (request.getSubjectName() != null) {
            List<String> subjectNameTokens = request.getSubjectNameTokens();
            for (int index = 0; index < subjectNameTokens.size(); index++) {
                addParameter("subjectNameToken_" + index, containing(subjectNameTokens.get(index)));
            }
        }

        List<AddressRequest> addressRequests = request.getAddresses();
        for (int index = 0; index < addressRequests.size(); index++) {
            addParameter("addressLevelIds_" + index, addressRequests.get(index).getAddressLevelIds());
        }

        List<SyncValue> syncValues = request.getSyncValues();
        for (int index = 0; index < syncValues.size(); index++) {
            SyncValue syncValue = syncValues.get(index);
            addParameter("syncConceptName_" + index, syncValue.getSyncConceptName());
            addParameter("syncConceptValues_" + index, syncValue.getSyncConceptValues());
        }
    }

    private void addParameters(ConceptFilterSearch filter) {
        int aliasIndex = filter.getAliasIndex();
        if (!filter.isExactSearch()) {
            // the template skips nulls when it numbers the values
            List<String> values = nonNullValues(filter);
            for (int index = 0; index < values.size(); index++) {
                addConceptParameter("conceptText_" + aliasIndex + "_" + index, containing(values.get(index)));
            }
        } else if (!CollectionUtils.isEmpty(filter.getColumnValues())) {
            List<String> values = nonNullValues(filter);
            addConceptParameter("conceptValues_" + aliasIndex, values.isEmpty() ? List.of("") : values);
        } else {
            addConceptParameter("conceptFrom_" + aliasIndex, Objects.requireNonNullElse(filter.getFrom(), ""));
            addConceptParameter("conceptTo_" + aliasIndex, Objects.requireNonNullElse(filter.getTo(), ""));
        }
    }

    /**
     * Types.OTHER lets Postgres read the value as the type of the column it is compared with. A value bound as a
     * string cannot be compared with a number or date column.
     */
    private void addConceptParameter(String key, Object value) {
        parameters.put(key, new SqlParameterValue(Types.OTHER, value));
    }

    private static List<String> nonNullValues(ConceptFilterSearch filter) {
        if (filter.getColumnValues() == null) return Collections.emptyList();
        return filter.getColumnValues().stream().filter(Objects::nonNull).collect(Collectors.toList());
    }

    private static String containing(String text) {
        return "%" + text + "%";
    }

    private List<String> getConceptNames(List<ConceptDTO> imageConcepts) {
        if(CollectionUtils.isEmpty(imageConcepts)) {
            return Collections.emptyList();
        }
        return imageConcepts.stream().map(concept -> concept.getName()).collect(Collectors.toList());
    }

    public MediaSearchQueryBuilder withPage(Page page) {
        parameters.put("offset", page.offset());
        parameters.put("limit", page.limit());
        return this;
    }

    public MediaSearchQueryBuilder allWithoutAnyLimitOrOffset() {
        searchTemplate.add("joinTablesAndColumns", null);
        searchTemplate.add("request", null);
        parameters.put("offset", 0);
        parameters.put("limit", Long.MAX_VALUE);
        return this;
    }

    public Query build() {
        String str = searchTemplate.render();
        logger.debug(str);
        return new Query(str, parameters);
    }

    public Query buildCountQuery() {
        String str = countTemplate.render();
        logger.debug(str);
        return new Query(str, parameters);
    }

    private void addParameter(String key, List value) {
        if (value != null && !value.isEmpty()) {
            parameters.put(key, value);
        }
    }

    private void addParameter(String key, Object value) {
        if (value != null) {
            parameters.put(key, value);
        }
    }

    private void addDefaultParameters() {
        searchTemplate.add("schemaName", OrgIdentityContextHolder.getDbSchema());
        countTemplate.add("schemaName", OrgIdentityContextHolder.getDbSchema());
        parameters.put("offset", 0);
        parameters.put("limit", 10);
    }
}
