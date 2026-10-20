use super::*;

#[tokio::test]
async fn each_layer_holds_only_changed_pages_and_the_chain_restores_the_ram() -> Result<()> {
    let root = tempfile::tempdir()?;
    let files = MemoryFiles::of(root.path());
    std::fs::create_dir(files.path())?;
    let page = |byte: u8| vec![byte; PAGE as usize];
    let bytes = 16 * PAGE;
    let ram = GuestRam::create(bytes)?;
    let mut layers = RamLayers::new(&ram);

    ram.file()
        .write_all_at(&[page(1), page(1)].concat(), 3 * PAGE)?;
    layers.save(&ram, &files, MemoryFiles::layer(1, 1)).await?;
    ram.file().write_all_at(&page(0), 3 * PAGE)?;
    ram.file().write_all_at(&page(2), 10 * PAGE)?;
    layers.save(&ram, &files, MemoryFiles::layer(1, 2)).await?;

    let size = |layer: &str| std::fs::metadata(files.file(layer)).unwrap().len();
    // Pages 3 and 4 in one run, then pages 3 and 10 in two.
    assert_eq!(size("ram-1-1.layer"), 8 + 16 + 2 * PAGE);
    assert_eq!(size("ram-1-2.layer"), 8 + 32 + 2 * PAGE);
    let mut expected = vec![0; bytes as usize];
    ram.file().read_exact_at(&mut expected, 0)?;
    let restored_ram = GuestRam::create(bytes)?;
    let restored = RamLayers::load(&restored_ram, &files, layers.layers.clone()).await?;
    let mut contents = vec![0; bytes as usize];
    restored_ram.file().read_exact_at(&mut contents, 0)?;
    assert_eq!(contents, expected);
    assert_eq!(restored.hashes, layers.hashes);

    // The second layer holds more than the first, so the chain merges into pages 4 and 10.
    layers.compact(&files, 1).await?;
    assert_eq!(layers.layers, ["ram-1-3.layer"]);
    assert_eq!(size("ram-1-3.layer"), 8 + 32 + 2 * PAGE);
    let merged_ram = GuestRam::create(bytes)?;
    RamLayers::load(&merged_ram, &files, layers.layers.clone()).await?;
    merged_ram.file().read_exact_at(&mut contents, 0)?;
    assert_eq!(contents, expected);

    Ok(())
}
