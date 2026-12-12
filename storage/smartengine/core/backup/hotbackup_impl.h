/*
 * Portions Copyright (c) 2023, ApeCloud Inc Holding Limited
 * Copyright (c) 2020, Alibaba Group Holding Limited
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once
#include "backup/hotbackup.h"
#include "db/db.h"
#include "logger/log_module.h"
#include "util/file_util.h"
#include "util/file_name.h"

namespace smartengine
{
namespace db
{
  class Snapshot;
}
namespace util
{

class BackupSnapshotImpl : public BackupSnapshot
{
public:
  virtual ~BackupSnapshotImpl() override;

  static BackupSnapshotImpl *get_instance();

  void destroy();

  virtual int lock_instance() override;
  virtual int unlock_instance() override;
  virtual int lock_one_step() override;
  virtual int unlock_one_step() override;
  virtual int check_lock_status() override;

public:
  // Check backup job and do init
  virtual int init(db::DB *db, const char *backup_tmp_dir_path = nullptr) override;
  // Create backup tmp dir
  virtual int create_tmp_dir(db::DB *db) override;
  // Cleanup backup tmp dir
  virtual int cleanup_tmp_dir(db::DB *db) override;
  // Get backup status
  virtual int get_backup_status(const char *&status) override;
  // Set backup status
  virtual int set_backup_status(const char *status) override;
  // Do a manual checkpoint and flush memtable
  virtual int do_checkpoint(db::DB *db, const char *backup_tmp_dir_path = nullptr) override;
  // Acquire snapshots and hard-link/copy manifest files
  virtual int accquire_backup_snapshot(db::DB *db,
                                       BackupSnapshotId *backup_id,
                                       db::BinlogPosition &binlog_pos) override;
  // Parse incremental manifest files and record the modified extent ids
  virtual int record_incremental_extent_ids(db::DB *db) override;
  // Release an old backup snapshot
  virtual int release_old_backup_snapshot(db::DB *db, BackupSnapshotId backup_id) override;
  // Release the current backup snapshot
  virtual int release_current_backup_snapshot(db::DB *db) override;
  // List all backup snapshots and return the backup ids
  virtual int list_backup_snapshots(std::vector<BackupSnapshotId> &backup_ids) override;
  // Get current backup id of the backup instance
  virtual BackupSnapshotId current_backup_id() override;

public:
  int try_exclusive_lock();
  int unlock_exclusive_lock();
  db::BackupSnapshotMap &get_backup_snapshot_map() { return backup_snapshot_map_; }

private:
  BackupSnapshotImpl();

private:
  int link_sst_files(db::DB *db);

  template <typename CurrentFileChecker, typename DataFileChecker, typename WalFileChecker>
  int link_files(db::DB *db,
                 CurrentFileChecker *current_file_checker,
                 DataFileChecker *data_file_checker,
                 WalFileChecker *wal_file_checker);

  template <typename FileChecker>
  int link_dir_files(db::DB *db,
                     const std::string &dir_path,
                     const std::vector<std::string> &files,
                     FileChecker *file_checker);
  BackupSnapshotId generate_backup_id();
  // Cleanup the tmp dir
  int do_cleanup(db::DB *db);
  void reset();

private:
  static const int free_tid_ = -1;
  // A backup job is in process
  std::atomic<int> process_tid_;
  std::atomic<bool> instance_locked_;

  const char *backup_status_;

  // The written manifest file after do checkpoint
  int64_t first_manifest_file_num_;
  // The written manifest file used when acquiring snapshots
  int64_t last_manifest_file_num_;
  // The size of last_manifest_file
  uint64_t last_manifest_file_size_;
  // The written WAL log file after switch memtable in acquiring_snapshots
  uint64_t last_wal_file_num_;
  // Binlog position of last trx
  db::BinlogPosition last_binlog_pos_;
  // The backup snapshot id of the last time
  BackupSnapshotId last_backup_id_;
  // The backup snapshot id of the backup instance, which is milliseconds since epoch
  std::atomic<BackupSnapshotId> cur_backup_id_;
  // current backup snapshot(snapshots of all subtables)
  db::MetaSnapshotSet cur_meta_snapshots_;
  // every backup snapshot has a map of meta snapshots(snapshots of all subtables)
  db::BackupSnapshotMap backup_snapshot_map_;
  std::string backup_tmp_dir_path_;
};

struct SSTFileChecker
{
  inline bool operator()(const util::FileType type, const uint64_t file_num)
  {
    return util::kDataFile == type;
  }
};

struct CurrentFileChecker
{
  inline bool operator()(const util::FileType type, const uint64_t file_num) { return type == util::kCurrentFile; }
};

struct DataDirFileChecker
{
  DataDirFileChecker(const uint64_t first_manifest_file_num,
      const uint64_t last_manifest_file_num)
      : first_manifest_file_num_(first_manifest_file_num),
        last_manifest_file_num_(last_manifest_file_num)
  {}
  inline bool operator()(const util::FileType &type, const uint64_t &file_num)
  {
    // clang-format off
    return (util::kDataFile == type)
        // for the last manifest file, can't copy all contents here, but only copy specified size of the last manifest
        // file, which is matched with the size of the last manifest file when backup snapshot created, will process the
        // last manifest file later.
        || (util::kManifestFile == type && file_num < last_manifest_file_num_ && file_num >= first_manifest_file_num_) 
        || (util::kCheckpointFile == type && file_num <= last_manifest_file_num_);
    // clang-format on
  }
  uint64_t first_manifest_file_num_;
  uint64_t last_manifest_file_num_;
};

struct WalDirFileChecker
{
  WalDirFileChecker(const uint64_t last_wal_file_num) : last_wal_file_num_(last_wal_file_num)
  {}
  inline bool operator()(const util::FileType &type, const uint64_t &file_num)
  {
    return (util::kWalFile == type && file_num < last_wal_file_num_);
  }
  uint64_t last_wal_file_num_;
};

// Compare through open handles so unlinking an immutable source does not
// destroy the evidence needed to validate a concurrently published target.
inline common::Status VerifyBackupContents(Env *env, SequentialFile *source,
                                           const std::string &destination)
{
  SequentialFile *raw_target = nullptr;
  common::Status status = env->NewSequentialFile(destination, raw_target, EnvOptions());
  std::unique_ptr<SequentialFile, memory::ptr_destruct_delete<SequentialFile>> target(raw_target);
  if (!status.ok()) return status;
  char source_buffer[8192];
  char target_buffer[8192];
  const auto read_chunk = [](SequentialFile *file, char *buffer, size_t *size) {
    *size = 0;
    while (*size < 8192) {
      common::Slice part;
      common::Status read = file->Read(8192 - *size, &part, buffer + *size);
      if (!read.ok()) return read;
      if (part.empty()) break;
      // Some Env implementations return a slice into their own storage.
      if (part.data() != buffer + *size) {
        memmove(buffer + *size, part.data(), part.size());
      }
      *size += part.size();
    }
    return common::Status::OK();
  };
  while (true) {
    size_t source_size = 0;
    size_t target_size = 0;
    status = read_chunk(source, source_buffer, &source_size);
    if (!status.ok()) return status;
    status = read_chunk(target.get(), target_buffer, &target_size);
    if (!status.ok()) return status;
    if (source_size != target_size ||
        memcmp(source_buffer, target_buffer, source_size) != 0) {
      return common::Status::Corruption("new backup destination differs from source: " + destination);
    }
    if (source_size < sizeof(source_buffer)) return common::Status::OK();
  }
}

// A backup snapshot normally protects immutable files with a hard link.  A
// restored data directory can live on a filesystem that rejects link(2),
// however, even though the source and destination are otherwise usable.  The
// manifest/checkpoint/WAL files selected by DataDirFileChecker and
// WalDirFileChecker are immutable at this point, so a complete copy is a safe
// fallback when linking them fails.  CURRENT (mutable) and kDataFile (*.sst,
// mutable extent containers in normal-file mode that may already be linked by
// do_checkpoint()) are deliberately excluded by the caller and remain link-only.
inline common::Status LinkFileWithCopyFallback(Env *env,
                                               const std::string &source,
                                               const std::string &destination,
                                               const bool allow_copy,
                                               common::Status *link_error = nullptr,
                                               bool *used_copy = nullptr)
{
  const common::Status destination_before_link = env->FileExists(destination);
  if (!destination_before_link.ok() && !destination_before_link.IsNotFound()) {
    return destination_before_link;
  }
  SequentialFile *raw_pinned_source = nullptr;
  common::Status source_open = common::Status::NotFound();
  if (allow_copy) {
    source_open = env->NewSequentialFile(source, raw_pinned_source, EnvOptions());
    if (!source_open.ok() && !source_open.IsNotFound()) return source_open;
  }
  std::unique_ptr<SequentialFile, memory::ptr_destruct_delete<SequentialFile>> source_handle(raw_pinned_source);
  common::Status link_status = env->LinkFile(source, destination);
  if (link_error != nullptr) *link_error = link_status;
  if (used_copy != nullptr) *used_copy = false;
  if (link_status.ok() || !allow_copy) return link_status;

  // LinkFile() is issued after a separate FileExists() check.  A manifest or
  // checkpoint can therefore disappear in that window while the snapshot
  // lifecycle advances.  Do not turn that expected race into a hard backup
  // failure; the later manifest/checkpoint validation decides whether the
  // omitted file is required.  A concurrently appearing destination must
  // match the source handle captured before the link call.
  const common::Status source_after_link = env->FileExists(source);
  const common::Status destination_after_link = env->FileExists(destination);
  if (source_after_link.IsNotFound()) {
    if (destination_before_link.IsNotFound() && destination_after_link.IsNotFound()) {
      return common::Status::OK();
    }
    if (destination_before_link.IsNotFound() && destination_after_link.ok()) {
      // The destination was absent before this attempt and appeared while the
      // source was being retired.  Compare it with the source inode that was
      // opened before LinkFile; a replacement or partial target cannot
      // masquerade as the publication from this invocation.
      if (source_handle == nullptr) {
        return common::Status::Corruption("source disappeared before backup destination could be verified: " + destination);
      }
      return VerifyBackupContents(env, source_handle.get(), destination);
    }
    return common::Status::Corruption("source disappeared with a pre-existing backup destination: " + destination);
  }
  if (!source_after_link.ok()) return source_after_link;

  // A destination left by a previous attempt is usable only when it is an
  // exact byte-for-byte copy of the immutable source.  Never accept existence
  // alone: a same-sized partial or stale file is not a valid backup.  Compare
  // through streaming chunk reads to avoid loading whole files into memory.
  if (destination_after_link.ok()) {
    if (source_handle != nullptr) {
      return VerifyBackupContents(env, source_handle.get(), destination);
    }
    SequentialFile *raw_reopened = nullptr;
    common::Status reopen = env->NewSequentialFile(source, raw_reopened, EnvOptions());
    if (!reopen.ok()) return reopen;
    std::unique_ptr<SequentialFile, memory::ptr_destruct_delete<SequentialFile>> reopened(raw_reopened);
    return VerifyBackupContents(env, reopened.get(), destination);
  }
  if (!destination_after_link.IsNotFound()) return destination_after_link;

  uint64_t file_size = 0;
  common::Status size_status = env->GetFileSize(source, &file_size);
  if (!size_status.ok()) return size_status;

  // Write away from the final name.  A failed append/sync/close is cleaned up,
  // leaving no half-file at the backup path; publish only after all checks pass.
  const std::string temporary = destination + ".copying-" + env->GenerateUniqueId();
  SequentialFile *raw_source = nullptr;
  WritableFile *raw_destination = nullptr;
  common::Status status = env->NewSequentialFile(source, raw_source, EnvOptions());
  if (!status.ok()) return status;
  std::unique_ptr<SequentialFile, memory::ptr_destruct_delete<SequentialFile>> source_file(raw_source);
  status = env->NewWritableFile(temporary, raw_destination, EnvOptions());
  if (!status.ok()) return status;
  std::unique_ptr<WritableFile, memory::ptr_destruct_delete<WritableFile>> destination_file(raw_destination);
  char buffer[64 * 1024];
  uint64_t copied = 0;
  while (copied < file_size) {
    const size_t requested = static_cast<size_t>(std::min<uint64_t>(sizeof(buffer), file_size - copied));
    common::Slice chunk;
    status = source_file->Read(requested, &chunk, buffer);
    if (!status.ok() || chunk.size() != requested) {
      if (status.ok()) status = common::Status::Corruption("source changed while copying: " + source);
      destination_file.reset();
      env->DeleteFile(temporary);
      return status;
    }
    status = destination_file->Append(chunk);
    if (!status.ok()) {
      destination_file.reset();
      env->DeleteFile(temporary);
      return status;
    }
    copied += chunk.size();
  }
  status = destination_file->Flush();
  if (status.ok()) status = destination_file->Sync();
  if (status.ok()) status = destination_file->Close();
  destination_file.reset();
  if (!status.ok()) {
    env->DeleteFile(temporary);
    return status;
  }
  uint64_t copied_size = 0;
  status = env->GetFileSize(temporary, &copied_size);
  if (status.ok() && copied_size != file_size) {
    status = common::Status::Corruption("copied backup size mismatch: " + temporary);
  }
  if (status.ok()) status = env->RenameFile(temporary, destination);
  if (!status.ok()) env->DeleteFile(temporary);
  if (status.ok() && used_copy != nullptr) *used_copy = true;
  return status;
}

template <typename CurrentFileChecker, typename DataFileChecker, typename WalFileChecker>
int BackupSnapshotImpl::link_files(db::DB *db,
                                   CurrentFileChecker *current_file_checker,
                                   DataFileChecker *data_file_checker,
                                   WalFileChecker *wal_file_checker)
{
  int ret = common::Status::kOk;
  if (IS_NULL(db)) {
    ret = common::Status::kInvalidArgument;
    SE_LOG(WARN, "db is nullptr", K(ret));
  } else {
    db->DisableFileDeletions();
    std::vector<std::string> data_files;
    std::vector<std::string> wal_files;
    if (FAILED(db->GetEnv()->GetChildren(db->GetName(), &data_files).code())) {
      SE_LOG(WARN, "Failed to get all files in data dir", K(ret));
    } else {
      if (current_file_checker && FAILED(link_dir_files(db, db->GetName(), data_files, current_file_checker))) {
        SE_LOG(WARN, "Failed to link current file", K(ret), "Dir", db->GetName());
      } else if (data_file_checker && FAILED(link_dir_files(db, db->GetName(), data_files, data_file_checker))) {
        SE_LOG(WARN, "Failed to link files in data dir", K(ret), "Dir", db->GetName());
      } else if (nullptr == wal_file_checker) {
        // skip link wal files
      } else if (FAILED(db->GetEnv()->GetChildren(db->GetDBOptions().wal_dir, &wal_files).code())) {
        SE_LOG(WARN, "Failed to get all files in wal dir", K(ret));
      } else if (FAILED(link_dir_files(db, db->GetDBOptions().wal_dir, wal_files, wal_file_checker))) {
        SE_LOG(WARN, "Failed to link files in wal dir", K(ret), "Dir", db->GetDBOptions().wal_dir);
      }
    }
    db->EnableFileDeletions(false);
  }
  return ret;
}

template<typename FileChecker>
int BackupSnapshotImpl::link_dir_files(db::DB *db, const std::string &dir_path,
    const std::vector<std::string> &files, FileChecker *file_checker)
{
  int ret = common::Status::kOk;
  if (IS_NULL(db) || IS_NULL(file_checker)) {
    ret = common::Status::kInvalidArgument;
    SE_LOG(WARN, "db or file_checker is nullptr", K(ret), KP(db), KP(file_checker));
  } else {
    int64_t file_num = 0;
    util::FileType type = kInvalidFileType;
    for (size_t i = 0; SUCCED(ret) && i < files.size(); i++) {
      // Ignore the file if we can't recognize it.
      if ((common::Status::kOk == FileNameUtil::parse_file_name(files[i], file_num, type)) &&
          file_checker->operator()(type, file_num)) {
        std::string file_path = dir_path + "/" + files[i];
        std::string link_file_path = backup_tmp_dir_path_ + "/" + files[i];
        common::Status destination_status = db->GetEnv()->FileExists(link_file_path);
        const bool link_only = (type == util::kCurrentFile || type == util::kDataFile);
        if (destination_status.ok() && link_only) {
          // CURRENT is mutable and kDataFile (*.sst) extent containers may
          // already be hard-linked by do_checkpoint(); both remain link-only
          // and skip when already present.
          SE_LOG(DEBUG, "Link-only backup file already exists", K(file_path), K(link_file_path));
        } else if (!destination_status.ok() && destination_status.code() != common::Status::kNotFound) {
          ret = destination_status.code();
          SE_LOG(WARN, "IO error when checking file", K(ret), K(link_file_path));
        } else if (FAILED(db->GetEnv()->FileExists(file_path).code())) {
          if (ret == common::Status::kNotFound) {
            // this file was deleted, skip, overwrite ret
            ret = common::Status::kOk;
          } else {
            SE_LOG(WARN, "IO error when checking file", K(ret), K(file_path));
          }
        } else {
          const bool allow_copy = !link_only;
          common::Status link_error;
          bool used_copy = false;
          common::Status link_status = LinkFileWithCopyFallback(db->GetEnv(),
                                                                file_path,
                                                                link_file_path,
                                                                allow_copy,
                                                                &link_error,
                                                                &used_copy);
          ret = link_status.code();
          if (FAILED(ret)) {
            SE_LOG(WARN,
                   "Failed to link/copy file",
                   K(ret),
                   "status",
                   link_status.ToString(),
                   K(file_path),
                   K(link_file_path));
          } else if (used_copy) {
            SE_LOG(WARN,
                   "LinkFile failed; copied immutable backup file",
                   "link_status",
                   link_error.ToString(),
                   K(file_path),
                   K(link_file_path));
          } else {
            SE_LOG(INFO, "Success to link file", K(ret), K(file_path), K(link_file_path));
          }
        }
      }
    }
  }
  return ret;
}

} // namespace util
} // namespace xengien
