// Creates an application user and basic indexes on first run
const dbName = process.env.MONGO_INITDB_DATABASE || 'clearvue';
const appUser = process.env.MONGO_APP_USERNAME || 'appuser';
const appPass = process.env.MONGO_APP_PASSWORD || 'apppass';


const admin = db.getSiblingDB('admin');
const appdb = db.getSiblingDB(dbName);


try {
appdb.createUser({
user: appUser,
pwd: appPass,
roles: [ { role: 'readWrite', db: dbName } ]
});
} catch (e) { /* user may already exist on re-run */ }


// Example indexes (adjust to real collections/fields)
try { appdb.customers.createIndex({ customer_number: 1 }, { unique: true }); } catch(e) {}
try { appdb.products.createIndex({ inventory_code: 1 }, { unique: true }); } catch(e) {}