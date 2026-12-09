package org.avniproject.etl.repository.sql;

import org.avniproject.etl.builder.OrganisationIdentityBuilder;
import org.avniproject.etl.domain.OrgIdentityContextHolder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.stringtemplate.v4.ST;
import org.stringtemplate.v4.STGroup;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

// avni-etl#181: new ST(String) compiles into the JVM-wide STGroup.defaultGroup, and every anonymous
// subtemplate (<list:{x | ...}>) is registered there under a new _subN name that is never removed.
public class StringTemplateDefaultGroupLeakTest {
    private static final int RENDERS = 100;
    // new ST(...) in any spelling (it compiles into the default group), or the default group used directly.
    private static final Pattern COMPILES_INTO_DEFAULT_GROUP =
            Pattern.compile("new\\s+(org\\.stringtemplate\\.v4\\.)?ST\\s*\\(|STGroup\\s*\\.\\s*defaultGroup");

    @BeforeEach
    public void setup() {
        OrgIdentityContextHolder.setContext(new OrganisationIdentityBuilder().withSchemaName("schema").build());
    }

    static int defaultGroupSize() {
        return STGroup.defaultGroup.getTemplateNames().size();
    }

    @Test
    public void mediaSearchQueriesDoNotGrowTheSharedDefaultGroup() {
        int before = defaultGroupSize();
        for (int i = 0; i < RENDERS; i++) {
            new MediaSearchQueryBuilder().build();
            new MediaSearchQueryBuilder().buildCountQuery();
        }
        assertEquals(before, defaultGroupSize(), "STGroup.defaultGroup grew while building media queries");
    }

    // Every template in src/main/resources that has an anonymous subtemplate.
    @ParameterizedTest
    @ValueSource(strings = {
            "/sql/etl/view/subjectView.sql.st",
            "/sql/etl/view/enrolmentView.sql.st",
            "/sql/etl/view/baseVisitsView.sql.st",
            "/sql/etl/view/multiselect_view.sql.st",
            "/sql/etl/view/expectedSessions.sql.st",
            "/sql/api/searchMedia.sql.st",
            "/sql/api/countMedia.sql.st"})
    public void templatesWithSubtemplatesDoNotGrowTheSharedDefaultGroup(String path) {
        String template = SqlFile.readFile(path);
        assertTrue(template.contains(":{"), path + " has no anonymous subtemplate any more; drop it from this list");
        int before = defaultGroupSize();
        for (int i = 0; i < RENDERS; i++) {
            SqlTemplate.of(template).add("schema_name", "s").render();
        }
        assertEquals(before, defaultGroupSize(), "STGroup.defaultGroup grew while rendering " + path);
    }

    // One shared private group would leak the same way: each template must get its own group.
    @Test
    public void eachTemplateGetsItsOwnGroup() {
        String template = "<columns:{c | <c>}>";
        assertNotSame(SqlTemplate.of(template).groupThatCreatedThisInstance, SqlTemplate.of(template).groupThatCreatedThisInstance);
    }

    @Test
    public void rendersAnonymousSubtemplates() {
        String template = "select <columns:{c | \"<c>\"}; separator=\", \"> from <schema>.<table>";
        ST viaOwnGroup = SqlTemplate.of(template).add("columns", List.of("a", "b c")).add("schema", "s").add("table", "t");
        assertEquals("select \"a\", \"b c\" from s.t", viaOwnGroup.render());
    }

    @Test
    public void productionCodeNeverCompilesIntoTheSharedDefaultGroup() throws IOException {
        Path main = Paths.get(System.getProperty("user.dir"), "src", "main", "java");
        assertTrue(Files.isDirectory(main), "run this test from the project root; no source folder at " + main);
        try (Stream<Path> files = Files.walk(main)) {
            List<String> offenders = files
                    .filter(p -> p.toString().endsWith(".java"))
                    .filter(p -> !p.endsWith(Paths.get("org/avniproject/etl/repository/sql/SqlTemplate.java")))
                    .filter(p -> {
                        try {
                            return COMPILES_INTO_DEFAULT_GROUP.matcher(Files.readString(p)).find();
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        }
                    })
                    .map(p -> main.relativize(p).toString())
                    .collect(Collectors.toList());
            assertEquals(List.of(), offenders, "use SqlTemplate.of(...) instead of new ST(...) or STGroup.defaultGroup");
        }
    }
}
