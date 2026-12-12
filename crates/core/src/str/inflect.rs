pub(super) fn plural(value: &str) -> String {
    inflect(value, 2)
}

pub(super) fn singular(value: &str) -> String {
    inflect(value, 1)
}

fn inflect(value: &str, count: isize) -> String {
    let (stem, word) = value.split_at(last_word(value));
    if word.is_empty() {
        return value.to_owned();
    }

    if let Some(acronym) = word.strip_suffix('s')
        && is_acronym(acronym)
    {
        return if count == 1 {
            format!("{stem}{acronym}")
        } else {
            value.to_owned()
        };
    }

    let changed = pluralizer::pluralize(word, count, false);
    if count != 1
        && is_acronym(word)
        && value.chars().any(char::is_lowercase)
        && changed.strip_suffix(['s', 'S']) == Some(word)
    {
        return format!("{stem}{word}s");
    }

    format!("{stem}{changed}")
}

fn is_acronym(word: &str) -> bool {
    word.chars().count() >= 2 && word.chars().all(char::is_uppercase)
}

fn last_word(value: &str) -> usize {
    let start = value
        .char_indices()
        .rev()
        .find(|(_, c)| !c.is_alphabetic())
        .map_or(0, |(index, c)| index + c.len_utf8());
    let word = &value[start..];
    let Some((last_upper, c)) = word.char_indices().rev().find(|(_, c)| c.is_uppercase()) else {
        return start;
    };

    let tail = &word[last_upper + c.len_utf8()..];
    if !tail.is_empty() && tail != "s" {
        return start + last_upper;
    }

    let run_start = word[..last_upper]
        .char_indices()
        .rev()
        .take_while(|(_, c)| c.is_uppercase())
        .last()
        .map_or(last_upper, |(index, _)| index);

    start + run_start
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case("photo", "photos")]
    #[case("photos", "photos")]
    #[case("hero", "heroes")]
    #[case("quiz", "quizzes")]
    #[case("wolf", "wolves")]
    #[case("category", "categories")]
    #[case("day", "days")]
    #[case("address", "addresses")]
    #[case("box", "boxes")]
    #[case("watch", "watches")]
    #[case("dish", "dishes")]
    #[case("status", "statuses")]
    #[case("analysis", "analyses")]
    #[case("person", "people")]
    #[case("salesperson", "salespeople")]
    #[case("child", "children")]
    #[case("human", "humans")]
    #[case("leaf", "leaves")]
    #[case("sheep", "sheep")]
    #[case("blog-post", "blog-posts")]
    #[case("user_profile", "user_profiles")]
    #[case("BlogPost", "BlogPosts")]
    #[case("Child", "Children")]
    #[case("CHILD", "CHILDREN")]
    #[case("VIDEO", "VIDEOS")]
    #[case("iPhone", "iPhones")]
    #[case("APIs", "APIs")]
    #[case("CPUs", "CPUs")]
    #[case("IDs", "IDs")]
    #[case("UserIDs", "UserIDs")]
    #[case("UserID", "UserIDs")]
    #[case("UserAPI", "UserAPIs")]
    #[case("PhotoURL", "PhotoURLs")]
    #[case("user_ID", "user_IDs")]
    #[case("UserIDS", "UserIDS")]
    #[case("UserSMS", "UserSMS")]
    #[case("UserNEWS", "UserNEWS")]
    #[case("UserBUS", "UserBUSES")]
    #[case("user_CHILD", "user_CHILDREN")]
    #[case("Is", "Are")]
    #[case("UserIs", "UserAre")]
    #[case("AP Is", "AP Are")]
    #[case("", "")]
    fn plurals_follow_english_rules(#[case] value: &str, #[case] expected: &str) {
        assert_eq!(plural(value), expected);
    }

    #[rstest]
    #[case("photos", "photo")]
    #[case("photo", "photo")]
    #[case("movies", "movie")]
    #[case("houses", "house")]
    #[case("wolves", "wolf")]
    #[case("user_categories", "user_category")]
    #[case("categories", "category")]
    #[case("addresses", "address")]
    #[case("boxes", "box")]
    #[case("watches", "watch")]
    #[case("statuses", "status")]
    #[case("status", "status")]
    #[case("analyses", "analysis")]
    #[case("people", "person")]
    #[case("salespeople", "salesperson")]
    #[case("blog-posts", "blog-post")]
    #[case("sheep", "sheep")]
    #[case("leaves", "leaf")]
    #[case("BlogPosts", "BlogPost")]
    #[case("Children", "Child")]
    #[case("USERS", "USER")]
    #[case("APIs", "API")]
    #[case("CPUs", "CPU")]
    #[case("SKUs", "SKU")]
    #[case("IDs", "ID")]
    #[case("URLs", "URL")]
    #[case("UserIDs", "UserID")]
    #[case("PhotoURLs", "PhotoURL")]
    #[case("user_IDs", "user_ID")]
    #[case("UserIDS", "UserID")]
    #[case("user_CHILDREN", "user_CHILD")]
    fn singulars_follow_english_rules(#[case] value: &str, #[case] expected: &str) {
        assert_eq!(singular(value), expected);
    }
}
