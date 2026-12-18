def count_samples_worker(pvfs_path, queue):
    from pvfs_tools.Core.pvfs_data_file import PvfsDataFile

    pvfs = PvfsDataFile()

    if not pvfs.open(str(pvfs_path)):
        queue.put(RuntimeError("Could not open PVFS"))
        return

    try:
        channels = list(pvfs._indexed_data_files.values())

        lengths = []

        for channel in channels:
            start = channel.get_start_time()
            end = channel.get_end_time()
            _, samples = channel.get_data(start, end)
            lengths.append(len(samples))

        queue.put(lengths[0])

    finally:
        pvfs.close()


def restore_legacy_nc_labels(path):
    """Give a test recording the repeated labels found in legacy catalogs."""
    from pvfs_tools.Core.pvfs_data_file import PvfsDataFile
    from sqlalchemy import text

    writer = PvfsDataFile()
    assert writer.open(str(path))
    try:
        with writer._database.session() as catalog:
            result = catalog.execute(text(
                "UPDATE experiment_channel_information_table SET name = 'NC' "
                "WHERE name IN ('NC_B', 'NC_C', 'NC_D')"
            ))
            assert result.rowcount == 3
        assert writer._save_database()
    finally:
        assert writer.close()
