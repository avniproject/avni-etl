package org.avniproject.etl.repository;

import org.junit.jupiter.api.Test;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;

/**
 * Consent and ConsentWithdrawal forms are left out of reporting by name (consent reporting is Phase 2).
 * Both queries that turn form types into tables must carry the same exclusion, so that neither reaches
 * TableMetadata.Type.valueOf / TableType.valueOf. They need no database.
 */
public class SchemaMetadataFormTypeSqlTest {
    private static final String CONSENT_EXCLUSION = "f.form_type not in ('Consent', 'ConsentWithdrawal')";

    @Test
    public void formTablesQueryLeavesOutConsentFormTypes() {
        assertThat(SchemaMetadataRepository.formTablesSql(), containsString(CONSENT_EXCLUSION));
    }

    @Test
    public void repeatableQuestionGroupsQueryLeavesOutTheSameConsentFormTypes() {
        assertThat(SchemaMetadataRepository.repeatableQuestionGroupsSql(), containsString(CONSENT_EXCLUSION));
    }
}
