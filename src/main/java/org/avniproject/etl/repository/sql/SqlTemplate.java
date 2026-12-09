package org.avniproject.etl.repository.sql;

import org.stringtemplate.v4.ST;
import org.stringtemplate.v4.STGroup;

/**
 * Use this instead of {@code new ST(String)}.
 * <p>
 * {@code new ST(String)} compiles into the JVM-wide {@link STGroup#defaultGroup}. Each anonymous subtemplate in the
 * template ({@code <list:{x | ...}>}) is registered there under a new name ({@code _sub1}, {@code _sub2}, ...) on every
 * compile and never removed, so a template rendered on every run leaks until the heap runs out (avni-etl#181).
 * A group per template is garbage collected with it. One shared private group would leak in the same way.
 */
public final class SqlTemplate {
    private SqlTemplate() {
    }

    public static ST of(String template) {
        return new ST(new STGroup(), template);
    }
}
