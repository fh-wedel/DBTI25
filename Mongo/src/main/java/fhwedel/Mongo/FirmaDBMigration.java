package fhwedel.Mongo;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;

public class FirmaDBMigration {

    private static final String MARIADB_URL = "jdbc:mariadb://localhost:3306/firma";
    private static final String MARIADB_USER = "root";
    private static final String MARIADB_PASS = "password";
    
    private static final String MONGODB_URL = "mongodb://localhost:27017";
    private static final String MONGODB_DB_NAME = "myMongoDB";

    public static void main(String[] args) {
        try (Connection mariaDbConnection = DriverManager.getConnection(MARIADB_URL, MARIADB_USER, MARIADB_PASS);
         MongoClient mongoClient = MongoClients.create(MONGODB_URL)) {
            MongoDatabase mongoDatabase = mongoClient.getDatabase(MONGODB_DB_NAME);

            System.out.println("Collection aus der MongoDB droppen: " + MONGODB_DB_NAME);
            mongoDatabase.getCollection("personal").drop();
            mongoDatabase.getCollection("maschinen").drop();
            mongoDatabase.getCollection("abteilung").drop();
            mongoDatabase.getCollection("gehalt").drop();

            System.out.println("Migriere Daten von MariaDB nach MongoDB");
            migrateSimpleTable(mariaDbConnection, mongoDatabase, "abteilung", "abt_nr");
            migrateSimpleTable(mariaDbConnection, mongoDatabase, "gehalt", "geh_stufe");
            migrateMaschinen(mariaDbConnection, mongoDatabase);
            migratePersonal(mariaDbConnection, mongoDatabase);

            System.out.println("Migration erfolgreich abgeschlossen!\n");

            System.out.println("Übersicht nach der Migration:");
            for (String name : mongoDatabase.listCollectionNames()) {
                System.out.println("Collection: " + name);
                mongoDatabase.getCollection(name).find().forEach(doc -> {

                    // Variante 1: Ausgabe in unformattierter Form
                    System.out.println("  Dokument: " + doc.toJson());
                    
                    // Variante 2: Ausgabe in formattierter Form
                    //System.out.println(prettyPrintUsingGson(doc.toJson()));
                    
                });
                System.out.print("\n");
            }
           
        } catch (SQLException e) {
            System.err.println("Fehler bei der MariaDB-Verbindung oder Abfrage: " + e.getMessage());
            e.printStackTrace();
        } catch (Exception e) {
            System.err.println("Ein unerwarteter Fehler ist aufgetreten: " + e.getMessage());
            e.printStackTrace();
        }
    }

    public static String prettyPrintUsingGson(String uglyJson) {
        Gson gson = new GsonBuilder().setPrettyPrinting().create();
        JsonElement jsonElement = JsonParser.parseString(uglyJson);
        String prettyJsonString = gson.toJson(jsonElement);
        return prettyJsonString;
    }

    private static void migrateSimpleTable(Connection conn, MongoDatabase db, String tableName, String idField) throws SQLException {
        System.out.println("Migriere Tabelle: " + tableName);
        MongoCollection<Document> collection = db.getCollection(tableName);
        String query = "SELECT * FROM " + tableName;

        try (Statement statement = conn.createStatement(); ResultSet resultSet = statement.executeQuery(query)) {
            while (resultSet.next()) {
                Document doc = new Document();
                ResultSetMetaData metaData = resultSet.getMetaData();
                int columnCount = metaData.getColumnCount();
                for (int i = 1; i <= columnCount; i++) {
                    String colName = metaData.getColumnName(i).toLowerCase();
                    if (colName.equalsIgnoreCase(idField)) {
                        doc.append("_id", resultSet.getObject(i));
                    } else {
                        doc.append(colName, resultSet.getObject(i));
                    }
                }
                collection.insertOne(doc);
            }
        }
        System.out.printf("-> %d Dokumente in Collection '%s' importiert.\n", collection.countDocuments(), tableName);
    }
    
    private static void migrateMaschinen(Connection conn, MongoDatabase db) throws SQLException {
        System.out.println("Migriere Tabelle: maschine");
        MongoCollection<Document> collection = db.getCollection("maschinen");
        String query = "SELECT * FROM maschine";
        
        try (Statement statement = conn.createStatement(); ResultSet resultSet = statement.executeQuery(query)) {
            while (resultSet.next()) {
                Document doc = new Document("_id", resultSet.getInt("mnr"))
                    .append("name", resultSet.getString("name"))
                    .append("verantwortlicher_pnr", resultSet.getInt("pnr"))
                    .append("ansch_datum", resultSet.getDate("ansch_datum"))
                    .append("neuwert", resultSet.getInt("neuwert"))
                    .append("zeitwert", resultSet.getInt("zeitwert"));
                collection.insertOne(doc);
            }
        }
        System.out.printf("-> %d Dokumente in Collection 'maschinen' importiert.\n", collection.countDocuments());
    }

    private static void migratePersonal(Connection conn, MongoDatabase db) throws SQLException {
        System.out.println("Migriere und kombiniere Daten für 'personal' Collection...");
        MongoCollection<Document> personalCollection = db.getCollection("personal");

        String query = "SELECT * FROM personal";
        try (Statement statement = conn.createStatement(); ResultSet personalResultSet = statement.executeQuery(query)) {
            while (personalResultSet.next()) {
                int pnr = personalResultSet.getInt("pnr");
                String gehStufe = personalResultSet.getString("geh_stufe");
                String abtNr = personalResultSet.getString("abt_nr");

                Document personalDoc = new Document("_id", pnr)
                        .append("name", personalResultSet.getString("name"))
                        .append("vorname", personalResultSet.getString("vorname"))
                        .append("krankenkasse", personalResultSet.getString("krankenkasse"));

                Document abteilungDoc = findOne(conn, "SELECT * FROM abteilung WHERE abt_nr = ?", abtNr);
                abteilungDoc.put("name", abteilungDoc.getString("name"));
                personalDoc.append("abteilung", abteilungDoc);

                Document gehaltDoc = findOne(conn, "SELECT * FROM gehalt WHERE geh_stufe = ?", gehStufe);
                personalDoc.append("gehalt", gehaltDoc);

                List<Document> kinder = findAll(conn, "SELECT * FROM kind WHERE pnr = ?", pnr);
                kinder.forEach(kind -> {
                    kind.put("k_name", kind.getString("k_name"));
                    kind.put("k_vorname", kind.getString("k_vorname"));
                });
                personalDoc.append("kinder", kinder);

                List<Object> praemien = new ArrayList<>();
                try (PreparedStatement praemieStatement = conn.prepareStatement("SELECT p_betrag FROM praemie WHERE pnr = ?")) {
                    praemieStatement.setInt(1, pnr);
                    ResultSet praemieResultSet = praemieStatement.executeQuery();
                    while (praemieResultSet.next()) {
                        praemien.add(praemieResultSet.getInt("p_betrag"));
                    }
                }
                personalDoc.append("praemien", praemien);

                personalCollection.insertOne(personalDoc);
                System.out.printf("  - Mitarbeiter '%s, %s' (PNR: %d) migriert.\n", personalResultSet.getString("name"), personalResultSet.getString("vorname"), pnr);
            }
        }
        System.out.printf("-> %d Dokumente in Collection 'personal' importiert.\n", personalCollection.countDocuments());
    }

    // Hilfsmethode für 1-zu-1 Lookups
    private static Document findOne(Connection conn, String query, Object param) throws SQLException {
        try (PreparedStatement statement = conn.prepareStatement(query)) {
            statement.setObject(1, param);
            ResultSet resultSet = statement.executeQuery();
            if (resultSet.next()) {
                Document doc = new Document();
                ResultSetMetaData metaData = resultSet.getMetaData();
                for (int i = 1; i <= metaData.getColumnCount(); i++) {
                    doc.append(metaData.getColumnName(i).toLowerCase(), resultSet.getObject(i));
                }
                return doc;
            }
        }
        return null;
    }

    // Hilfsmethode für 1-zu-N Lookups
    private static List<Document> findAll(Connection conn, String query, Object param) throws SQLException {
        List<Document> results = new ArrayList<>();
        try (PreparedStatement statement = conn.prepareStatement(query)) {
            statement.setObject(1, param);
            ResultSet resultSet = statement.executeQuery();
            while (resultSet.next()) {
                Document doc = new Document();
                ResultSetMetaData metaData = resultSet.getMetaData();
                for (int i = 1; i <= metaData.getColumnCount(); i++) {
                    if (!metaData.getColumnName(i).equalsIgnoreCase("pnr")) {
                         doc.append(metaData.getColumnName(i).toLowerCase(), resultSet.getObject(i));
                    }
                }
                results.add(doc);
            }
        }
        return results;
    }

}