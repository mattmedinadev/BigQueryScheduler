const CHUNK_SIZE = 100;
const SHEET_ID1 = "1zqxnw0zImlWPSQU9yebcpEjfCxTSV2FiH6FtJjMIn-o";
const SHEET_ID2 = "1huZUNnzKUJkh3nCA9ICbAbHHxidMiXyYWrVlHKBxYzU";
const BQ_PROJECT_ID = "polished-bridge-398122";
const BQ_DATASET_ID = "CitizenDisability";

const path = require("path");
const moment = require("moment");
const cron = require("node-cron");
const { google } = require("googleapis");
const { BigQuery } = require("@google-cloud/bigquery");
const auth = new google.auth.GoogleAuth({
  keyFile: path.join(__dirname, "service-accounts.json"),
  scopes: ["https://www.googleapis.com/auth/spreadsheets.readonly"],
});
const bigquery = new BigQuery({
  projectId: BQ_PROJECT_ID,
  keyFilename: path.join(__dirname, "service-accounts.json"),
});

async function insertRowsInChunks(datasetId, tableId, rows) {
  for (let i = 0; i < rows.length; i += CHUNK_SIZE) {
    const chunk = rows.slice(i, i + CHUNK_SIZE);

    try {
      await bigquery.dataset(datasetId).table(tableId).insert(chunk, {
        ignoreUnknownValues: true,
        skipInvalidRows: true,
      });
      console.log(`✅ Inserted rows ${i + 1} to ${i + chunk.length}`);
    } catch (err) {
      console.error(`❌ Error inserting rows ${i + 1} to ${i + chunk.length}:`);
      if (err.name === "PartialFailureError") {
        err.errors.forEach((error) => {
          console.error(error.errors);
        });
      } else {
        console.error(err.errors || err);
      }
    }
  }
}

const fetchDiscoverTab = async (sheetsAPI) => {
  const { data } = await sheetsAPI.spreadsheets.get({
    spreadsheetId: SHEET_ID1,
  });
  const tabs = data.sheets.map((sheet) => sheet.properties.title);
  const discoverTab = tabs.find(
    (tab) => tab === "Discover your SSDI Eligibility"
  );
  if (discoverTab) {
    const { data: sheetData } = await sheetsAPI.spreadsheets.values.get({
      spreadsheetId: SHEET_ID1,
      range: `${discoverTab}!A2:AJ`,
    });
    const headers = [
      "Date",
      "FirstName",
      "LastName",
      "Email",
      "SFStatus",
      "PhoneNumber",
      "DateOfBirth",
      "ZipCode",
      "SocialSecurityBenefitsStatus",
      "OutOfWorkForAtLeastAYear",
      "Worked5OutOfLast10Years",
      "IsAttorneyHelpingWithCase",
      "IsBeingTreatedByMedicalProfessional",
      "LastYearWorked",
      "BeneficiaryAge",
      "IsUSVeteran",
      "GCLID",
      "FBLID",
      "TTClid",
      "RRClid",
      "UtmSource",
      "UtmMedium",
      "UtmCampaign",
      "UtmTerm",
      "UtmContent",
      "UtmAdId",
      "Age",
      "Variant",
      "TrustedFormURL",
      "IPAddress",
      "UserAgent",
      "IsMobile",
      "Count",
      "WeekNum",
      "Year",
      "CombinedName",
    ];
    const rows = sheetData.values || [];
    const formattedRows = rows.map((row) => {
      const obj = {};
      headers.forEach((header, index) => {
        let value = row[index] || "";

        if (header === "Date") {
          value = moment(value, ["M/D/YYYY", "MM/DD/YYYY"]).format(
            "YYYY-MM-DD"
          );
        } else if (header === "DateOfBirth") {
          if (!isNaN(value)) {
            value = moment("1899-12-30")
              .add(Number(value), "days")
              .format("YYYY-MM-DD");
          } else if (
            moment(value, ["M/D/YYYY", "MM/DD/YYYY"], true).isValid()
          ) {
            value = moment(value, ["M/D/YYYY", "MM/DD/YYYY"]).format(
              "YYYY-MM-DD"
            );
          } else {
            value = null;
          }
        } else if (header === "SFStatus" && value === "#N/A") {
          value = "";
        }

        obj[header] = value;
      });
      return obj;
    });
    const truncateQuery = `TRUNCATE TABLE \`${BQ_PROJECT_ID}.${BQ_DATASET_ID}.bronze_leads\``;
    const [truncateJob] = await bigquery.createQueryJob({
      query: truncateQuery,
    });
    await truncateJob.getQueryResults();
    console.log(`=============>: Table bronze_leads truncated successfully.`);
    await insertRowsInChunks(BQ_DATASET_ID, "bronze_leads", formattedRows);
  } else {
    console.log("Discover Tab not found.");
  }
};

const fetchSalesforceTab = async (sheetsAPI) => {
  const { data } = await sheetsAPI.spreadsheets.get({
    spreadsheetId: SHEET_ID2,
  });
  const tabs = data.sheets.map((sheet) => sheet.properties.title);
  const salesforceTab = tabs.find((tab) => tab === "Sheet1");
  if (salesforceTab) {
    const { data: sheetData } = await sheetsAPI.spreadsheets.values.get({
      spreadsheetId: SHEET_ID2,
      range: `${salesforceTab}!A2:X`,
    });
    const headers = [
      "Claimant",
      "CreatedDateTime",
      "CallDisposition",
      "IsConverted",
      "DuplicateOf",
      "Status",
      "EliminateReason",
      "EliminateSubDisposition",
      "LeadSource",
      "SignupDateTime",
      "MailingZipStateAbbrev",
      "Email",
      "Phone",
      "UtmSource",
      "UtmMedium",
      "UtmCampaign",
      "UtmTerm",
      "UtmContent",
      "Fbclid",
      "Clid",
      "ClidReddit",
      "ClidTiktok",
      "TpUrl",
      "UtmUrl",
    ];
    const rows = sheetData.values || [];
    const formattedRows = rows.map((row) => {
      const obj = {};
      headers.forEach((header, index) => {
        let value = row[index] || "";

        if (header === "CreatedDateTime") {
          if (moment(value, "M/D/YYYY, h:mm A").isValid()) {
            value = moment(value, "M/D/YYYY, h:mm A").format(
              "YYYY-MM-DD HH:mm:ss"
            );
          } else {
            value = null;
          }
        } else if (header === "IsConverted") {
          value = Boolean(value);
        } else if (header === "SignupDateTime") {
          if (moment(value, "M/D/YYYY, h:mm A").isValid()) {
            value = moment(value, "M/D/YYYY, h:mm A").format(
              "YYYY-MM-DD HH:mm:ss"
            );
          } else {
            value = null;
          }
        }

        obj[header] = value;
      });

      return obj;
    });
    const truncateQuery = `TRUNCATE TABLE \`${BQ_PROJECT_ID}.${BQ_DATASET_ID}.bronze_salesforce_leads\``;
    const [truncateJob] = await bigquery.createQueryJob({
      query: truncateQuery,
    });
    await truncateJob.getQueryResults();
    console.log(
      `=============>: Table bronze_salesforce_leads truncated successfully.`
    );
    await insertRowsInChunks(
      BQ_DATASET_ID,
      "bronze_salesforce_leads",
      formattedRows
    );
  } else {
    console.log("Salesforce Tab not found.");
  }
};

async function fetchSheets() {
  const client = await auth.getClient();
  const sheetsAPI = google.sheets({ version: "v4", auth: client });
  fetchDiscoverTab(sheetsAPI);
  fetchSalesforceTab(sheetsAPI);
}

fetchSheets();

cron.schedule(
  "0 0 * * 0",
  () => {
    console.log("Running scheduled task to fetch sheets data...");
    fetchSheets()
      .then(() => console.log("Scheduled task completed successfully."))
      .catch((err) => console.error("Error in scheduled task:", err));
  },
  {
    scheduled: true,
    timezone: "America/New_York",
  }
);
