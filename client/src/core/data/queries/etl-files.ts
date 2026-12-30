import { gql } from "@apollo/client";

export const STORAGE_LOCATIONS = gql`query EtlStorageLocations { etlStorageLocations }`;
export const SAVE_STORAGE = gql`mutation EtlSaveStorageLocation($input: JSON!) { etlSaveStorageLocation(input: $input) }`;
export const FILES = gql`query EtlFiles($locationId: Int!, $folder: String, $cursor: String) { etlFiles(locationId: $locationId, folder: $folder, cursor: $cursor) }`;
export const FILE_HISTORY = gql`query EtlFileHistory($locationId: Int!, $before: Int) { etlFileHistory(locationId: $locationId, before: $before) }`;
export const FILE_PREVIEW = gql`query EtlFilePreview($locationId: Int!, $key: String!, $options: JSON) { etlFilePreview(locationId: $locationId, key: $key, options: $options) }`;
export const STORAGE_FOLDER = gql`mutation EtlStorageFolder($locationId: Int!, $key: String!) { etlStorageFolder(locationId: $locationId, key: $key) }`;
export const FILE_TRIGGERS = gql`query EtlFileTriggers { etlFileTriggers }`;
export const SAVE_FILE_TRIGGER = gql`mutation EtlSaveFileTrigger($input: JSON!) { etlSaveFileTrigger(input: $input) }`;
export const RUN_FILE_SCAN = gql`mutation EtlRunFileScan($id: Int!, $key: String) { etlRunFileScan(id: $id, key: $key) }`;
export const IMPORT_TABLES = gql`query EtlImportTables($locationId: Int!, $connectionId: Int!, $schema: String, $table: String) { etlImportTables(locationId: $locationId, connectionId: $connectionId, schema: $schema, table: $table) }`;
export const REVIEW_IMPORT = gql`mutation EtlReviewFileImport($input: JSON!) { etlReviewFileImport(input: $input) }`;
export const RUN_IMPORT = gql`mutation EtlRunFileImport($input: JSON!) { etlRunFileImport(input: $input) }`;
