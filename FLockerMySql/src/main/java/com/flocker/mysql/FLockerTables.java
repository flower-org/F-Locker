package com.flocker.mysql;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Names of F-Locker's three tables, e.g. {@code FLockerTables.withPrefix("flows_")} to keep them apart from an
 * application's own {@code resource} table, or to run independent sets of locks in one database.
 *
 * <p>Names are validated, since they are put into SQL: each is a table name, optionally qualified with a database
 * ({@code db.table}), with every part made of letters, digits, {@code _} and {@code $}, at most 64 characters. The
 * resource and parenthood table names are limited to {@value #MAX_REFERENCING_TABLE} characters, as their foreign
 * keys get names generated from them, such as {@code resource_ibfk_1}, which must fit in 64 characters as well (on
 * MariaDB, 57 characters already don't).
 */
public final class FLockerTables {
    public static final String DEFAULT_LOCK = "lock";
    public static final String DEFAULT_RESOURCE = "resource";
    public static final String DEFAULT_PARENTHOOD = "parenthood";

    /** The longest resource or parenthood table name: 64 characters, less the {@code _ibfk_N} of a foreign key. */
    public static final int MAX_REFERENCING_TABLE = 56;

    private static final Pattern PART = Pattern.compile("[A-Za-z0-9_$]{1,64}");
    private static final String SCHEMA_RESOURCE = "flocker-schema.sql";
    private static final Pattern CREATE_TABLE = Pattern.compile("CREATE TABLE IF NOT EXISTS `(\\w+)` \\(");
    private static final Pattern REFERENCES = Pattern.compile("REFERENCES `(\\w+)` \\(");

    // After PART: of() validates with it during class initialization
    /** {@code lock}, {@code resource} and {@code parenthood}. */
    public static final FLockerTables DEFAULT = of(DEFAULT_LOCK, DEFAULT_RESOURCE, DEFAULT_PARENTHOOD);

    private final String lock;
    private final String resource;
    private final String parenthood;

    private FLockerTables(String lock, String resource, String parenthood) {
        this.lock = lock;
        this.resource = resource;
        this.parenthood = parenthood;
    }

    /**
     * Tables with the given names.
     *
     * @throws IllegalArgumentException if a name is invalid, or two are the same
     */
    public static FLockerTables of(String lock, String resource, String parenthood) {
        validate(lock, "lock", 64);
        validate(resource, "resource", MAX_REFERENCING_TABLE);
        validate(parenthood, "parenthood", MAX_REFERENCING_TABLE);
        // Not Set.of, which throws on duplicates before this message could
        Set<String> distinct = new HashSet<>(List.of(
                lock.toLowerCase(Locale.ROOT), resource.toLowerCase(Locale.ROOT), parenthood.toLowerCase(Locale.ROOT)));
        if (distinct.size() != 3) {
            throw new IllegalArgumentException(
                    "table names must be distinct: " + lock + ", " + resource + ", " + parenthood);
        }
        return new FLockerTables(lock, resource, parenthood);
    }

    /** The default table names with {@code prefix} prepended, e.g. {@code flows_resource}. */
    public static FLockerTables withPrefix(String prefix) {
        return of(prefix + DEFAULT_LOCK, prefix + DEFAULT_RESOURCE, prefix + DEFAULT_PARENTHOOD);
    }

    public String lock() {
        return lock;
    }

    public String resource() {
        return resource;
    }

    public String parenthood() {
        return parenthood;
    }

    /**
     * The {@code CREATE TABLE IF NOT EXISTS} statements for these tables, from
     * {@code com/flocker/mysql/flocker-schema.sql}. F-Locker doesn't run them itself.
     */
    public List<String> createStatements() {
        String schema;
        try (InputStream in = FLockerTables.class.getResourceAsStream(SCHEMA_RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException(SCHEMA_RESOURCE + " not found");
            }
            schema = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        StringBuilder noComments = new StringBuilder();
        for (String line : schema.split("\n", -1)) {
            int comment = line.indexOf("--");
            noComments.append(comment >= 0 ? line.substring(0, comment) : line).append('\n');
        }
        List<String> statements = new ArrayList<>();
        for (String statement : noComments.toString().split(";", -1)) {
            if (statement.isBlank()) {
                continue;
            }
            Matcher create = CREATE_TABLE.matcher(statement);
            if (!create.find()) {
                throw new IllegalStateException("unexpected statement in " + SCHEMA_RESOURCE + ": " + statement);
            }
            String renamed = statement.substring(0, create.start())
                    + "CREATE TABLE IF NOT EXISTS " + quote(forDefault(create.group(1))) + " ("
                    + statement.substring(create.end());
            statements.add(REFERENCES.matcher(renamed)
                    .replaceAll(reference -> Matcher.quoteReplacement(
                            "REFERENCES " + quote(forDefault(reference.group(1))) + " ("))
                    .strip());
        }
        return statements;
    }

    /**
     * The resource table under {@code alias}, for another module's query to join. The alias is put into SQL as it is,
     * unquoted, so it mustn't be a reserved word: that isn't checked, and the query would fail.
     *
     * @throws IllegalArgumentException if the alias isn't letters, digits and {@code _}, not starting with a digit
     */
    public ResourceJoin resourceJoin(String alias) {
        return new ResourceJoin(quote(resource), alias);
    }

    /** Replaces {@code {lock}}, {@code {resource}} and {@code {parenthood}} in {@code template} with quoted names. */
    String render(String template) {
        return template
                .replace("{lock}", quote(lock))
                .replace("{resource}", quote(resource))
                .replace("{parenthood}", quote(parenthood));
    }

    private String forDefault(String defaultName) {
        switch (defaultName) {
            case DEFAULT_LOCK:
                return lock;
            case DEFAULT_RESOURCE:
                return resource;
            case DEFAULT_PARENTHOOD:
                return parenthood;
            default:
                throw new IllegalStateException("unknown table in " + SCHEMA_RESOURCE + ": " + defaultName);
        }
    }

    private static String quote(String name) {
        StringBuilder quoted = new StringBuilder();
        for (String part : name.split("\\.", -1)) {
            if (quoted.length() > 0) {
                quoted.append('.');
            }
            quoted.append('`').append(part).append('`');
        }
        return quoted.toString();
    }

    /** {@code maxTable} limits the table part of the name; a database qualifier may have 64 characters. */
    private static void validate(String name, String which, int maxTable) {
        Objects.requireNonNull(name, which);
        String[] parts = name.split("\\.", -1);
        boolean valid = parts.length <= 2 && parts[parts.length - 1].length() <= maxTable;
        for (String part : parts) {
            valid &= PART.matcher(part).matches();
        }
        if (!valid) {
            throw new IllegalArgumentException("invalid " + which + " table name '" + name
                    + "': expected [db.]table, letters, digits, _ and $, with a table name of at most " + maxTable
                    + " characters");
        }
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof FLockerTables
                && lock.equals(((FLockerTables) o).lock)
                && resource.equals(((FLockerTables) o).resource)
                && parenthood.equals(((FLockerTables) o).parenthood);
    }

    @Override
    public int hashCode() {
        return Objects.hash(lock, resource, parenthood);
    }

    @Override
    public String toString() {
        return "FLockerTables[lock=" + lock + ", resource=" + resource + ", parenthood=" + parenthood + "]";
    }
}
