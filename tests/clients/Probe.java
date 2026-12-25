import java.sql.*;
import java.util.*;

class Probe {
    static void require(boolean ok, String what) {
        if (!ok) throw new AssertionError(what);
    }
    public static void main(String[] args) throws Exception {
        Properties p=new Properties();
        p.setProperty("user","lab");
        p.setProperty("sslmode","disable");
        p.setProperty("prepareThreshold","1");
        p.setProperty("socketTimeout","12");
        try (Connection c=DriverManager.getConnection("jdbc:postgresql://127.0.0.1:"+Integer.parseInt(args[0])+"/lab",p)) {
            DatabaseMetaData db=c.getMetaData();
            System.out.println("PostgreSQL JDBC "+db.getDriverVersion());
            try(PreparedStatement q=c.prepareStatement("SELECT machine, value, recorded_at, description, payload, seq FROM client_samples WHERE machine=?")){
                for(String machine:List.of("M7","M8","M7")) {
                    q.setString(1,machine);
                    try(ResultSet rows=q.executeQuery()) {
                        require(rows.next(),"missing "+machine);
                        require(rows.getString(1).equals(machine),"identifier");
                        require(rows.getDouble(2)==(machine.equals("M7")?22:31),"value");
                        require(rows.getTimestamp(3).toInstant().toString().equals("2025-01-01T00:00:00Z"),"timestamp");
                        require((rows.getString(4)==null)==machine.equals("M7"),"null");
                        require(rows.getString(5).contains("9007199254740993"),"document");
                        require(rows.getLong(6)==9007199254740993L,"BIGINT");
                        require(!rows.next(),"duplicate");
                    }
                }
            }
            System.out.println("PASS JDBC repeated prepared query, types, JSONB and NULL");
            try (Statement s=c.createStatement()) {
                s.execute("SELECT * FROM missing_relation");
                throw new AssertionError("unknown table succeeded");
            } catch(SQLException e) { require(e.getSQLState().equals("42P01"),"SQLSTATE "+e.getSQLState()); }
            try (ResultSet schemas=db.getSchemas()) {
                boolean found=false;
                while(schemas.next())found |= schemas.getString("TABLE_SCHEM").equals("public");
                require(found,"public schema not visible");
            }
            try(ResultSet tables=db.getTables("lab","public","client_samples",new String[]{"TABLE"})){
                require(tables.next() && "client_samples".equals(tables.getString("TABLE_NAME")),"table catalog");
                require(!tables.next(),"unexpected table");
            }
            try(ResultSet columns=db.getColumns("lab","public","client_samples","%")){
                Map<String,String> names=new LinkedHashMap<>();
                while(columns.next())names.put(columns.getString("COLUMN_NAME"),columns.getString("TYPE_NAME"));
                require(names.size()==6 && "jsonb".equals(names.get("payload")) && "int8".equals(names.get("seq")),"column metadata "+names);
            }
            try(ResultSet keys=db.getPrimaryKeys("lab","public","client_samples")){
                require(keys.next()&&"machine".equals(keys.getString("COLUMN_NAME")),"primary key metadata");
            }
            System.out.println("PASS JDBC catalogs, columns and primary keys");
        }
    }
}
