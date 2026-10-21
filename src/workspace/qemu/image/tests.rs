use std::{collections::BTreeSet, net::Ipv4Addr};

use super::*;
use crate::workspace::capabilities::NetworkManager;

/// Lays out an image directory named `name` as a build leaves it, built from `recipe`.
fn image(root: &Path, name: &str, recipe: Recipe) {
    let directory = root.join(name);
    std::fs::create_dir_all(&directory).unwrap();
    for file in [IMAGE_DISK, IMAGE_SEED] {
        std::fs::write(directory.join(file), "").unwrap();
    }
    let metadata = ImageMetadata {
        platform: "linux".into(),
        root: recipe.root().into(),
        recipe,
    };
    std::fs::write(
        directory.join(METADATA),
        serde_json::to_vec(&metadata).unwrap(),
    )
    .unwrap();
}

#[tokio::test]
async fn an_image_the_root_has_is_used_without_building() {
    let root = tempfile::tempdir().unwrap();
    let recipe = Recipe::from(Base::Ubuntu2604);
    image(root.path(), &recipe.id(), recipe.clone());

    let image = VmImageCache::new(root.path())
        .ensure(
            &recipe,
            &CapabilityProvider {
                network: NetworkManager::new((Ipv4Addr::LOCALHOST, 0).into())
                    .await
                    .unwrap(),
            },
            Accelerator::Tcg,
        )
        .await
        .unwrap();
    assert_eq!(image.disk, root.path().join(recipe.id()).join(IMAGE_DISK));
    let metadata = ImageMetadata::read(&image.disk).await.unwrap();
    assert_eq!(metadata.recipe, recipe);
    assert_eq!(metadata.root, "sudo");
}

#[tokio::test]
async fn prune_keeps_only_current_images_and_downloads() {
    let root = tempfile::tempdir().unwrap();
    let alpine = Recipe::from(Base::Alpine324);
    let user = Recipe {
        packages: vec!["jq".into()],
        ..alpine.clone()
    };
    image(root.path(), &alpine.id(), alpine.clone());
    image(root.path(), &user.id(), user.clone());
    // Built before a recipe or its build changed: the same recipe now has another ID.
    image(root.path(), "0123", alpine);
    std::fs::create_dir(root.path().join(".build-interrupted")).unwrap();
    let downloads = root.path().join(DOWNLOADS);
    std::fs::create_dir(&downloads).unwrap();
    std::fs::write(downloads.join(Base::Alpine324.sha256()), "").unwrap();
    std::fs::write(downloads.join("retired"), "").unwrap();

    let removed: BTreeSet<_> = VmImageCache::new(root.path())
        .prune()
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(
        removed,
        BTreeSet::from([
            root.path().join(".build-interrupted"),
            root.path().join("0123"),
            downloads.join("retired"),
        ])
    );
    let left: BTreeSet<_> = std::fs::read_dir(root.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(
        left,
        BTreeSet::from([
            Recipe::from(Base::Alpine324).id(),
            user.id(),
            DOWNLOADS.to_owned(),
            LOCK.to_owned()
        ])
    );
}
