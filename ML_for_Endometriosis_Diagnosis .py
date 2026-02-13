#!/usr/bin/env python
# coding: utf-8

# In[1]:


import pandas
import os

# This query represents dataset "Control Group" for domain "condition" and was generated for All of Us Registered Tier Dataset v8
dataset_20098293_condition_sql = """
    SELECT
        c_occurrence.person_id,
        c_standard_concept.concept_name as standard_concept_name,
        c_occurrence.condition_start_datetime 
    FROM
        ( SELECT
            * 
        FROM
            `""" + os.environ["WORKSPACE_CDR"] + """.condition_occurrence` c_occurrence 
        WHERE
            (
                condition_concept_id IN (SELECT
                    DISTINCT c.concept_id 
                FROM
                    `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` c 
                JOIN
                    (SELECT
                        CAST(cr.id as string) AS id       
                    FROM
                        `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` cr       
                    WHERE
                        concept_id IN (133834, 134736, 135215, 140168, 140673, 194133, 194696, 194992, 196523, 197236, 197610, 197672, 197684, 199067, 200219, 201820, 201909, 24134, 254443, 257007, 257628, 27674, 317009, 318736, 318800, 320128, 37110488, 37205049, 37206607, 37309640, 374919, 377853, 4012198, 4023572, 40319772, 4034006, 40405599, 40443308, 4046660, 4047650, 4056621, 4056622, 4074815, 4078455, 4095940, 4142479, 4147829, 4152280, 4181351, 4185932, 4223659, 4242733, 4302555, 432738, 432867, 433736, 436070, 436659, 436940, 439080, 439081, 440704, 442077, 443431, 45757810, 46272830, 74396, 75576, 75860, 75863, 79145, 80809)       
                        AND full_text LIKE '%_rank1]%'      ) a 
                        ON (c.path LIKE CONCAT('%.', a.id, '.%') 
                        OR c.path LIKE CONCAT('%.', a.id) 
                        OR c.path LIKE CONCAT(a.id, '.%') 
                        OR c.path = a.id) 
                WHERE
                    is_standard = 1 
                    AND is_selectable = 1)
            )  
            AND (
                c_occurrence.PERSON_ID IN (SELECT
                    distinct person_id  
                FROM
                    `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_person` cb_search_person  
                WHERE
                    cb_search_person.person_id IN (SELECT
                        person_id 
                    FROM
                        `""" + os.environ["WORKSPACE_CDR"] + """.person` p 
                    WHERE
                        sex_at_birth_concept_id IN (45878463) ) 
                    AND cb_search_person.person_id IN (SELECT
                        criteria.person_id 
                    FROM
                        (SELECT
                            DISTINCT person_id, entry_date, concept_id 
                        FROM
                            `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_all_events` 
                        WHERE
                            person_id IN (SELECT
                                person_id 
                            FROM
                                `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_all_events` 
                            WHERE
                                concept_id IN(SELECT
                                    DISTINCT c.concept_id 
                                FROM
                                    `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` c 
                                JOIN
                                    (SELECT
                                        CAST(cr.id as string) AS id       
                                    FROM
                                        `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` cr       
                                    WHERE
                                        concept_id IN (4251314, 4269232, 4142956, 4296594)       
                                        AND full_text LIKE '%_rank1]%'      ) a 
                                        ON (c.path LIKE CONCAT('%.', a.id, '.%') 
                                        OR c.path LIKE CONCAT('%.', a.id) 
                                        OR c.path LIKE CONCAT(a.id, '.%') 
                                        OR c.path = a.id) 
                                WHERE
                                    is_standard = 1 
                                    AND is_selectable = 1) 
                                AND is_standard = 1 
                            UNION
                            DISTINCT SELECT
                                person_id 
                            FROM
                                `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_all_events` 
                            WHERE
                                concept_id IN (2109452, 2109451) 
                                AND is_standard = 0 )) criteria ) 
                            AND cb_search_person.person_id NOT IN (SELECT
                                criteria.person_id 
                            FROM
                                (SELECT
                                    DISTINCT person_id, entry_date, concept_id 
                                FROM
                                    `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_all_events` 
                                WHERE
                                    (concept_id IN(SELECT
                                        DISTINCT c.concept_id 
                                    FROM
                                        `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` c 
                                    JOIN
                                        (SELECT
                                            CAST(cr.id as string) AS id       
                                        FROM
                                            `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` cr       
                                        WHERE
                                            concept_id IN (4195507, 4072148, 4176409, 4200841, 197033, 433527)       
                                            AND full_text LIKE '%_rank1]%'      ) a 
                                            ON (c.path LIKE CONCAT('%.', a.id, '.%') 
                                            OR c.path LIKE CONCAT('%.', a.id) 
                                            OR c.path LIKE CONCAT(a.id, '.%') 
                                            OR c.path = a.id) 
                                    WHERE
                                        is_standard = 1 
                                        AND is_selectable = 1) 
                                    AND is_standard = 1 )) criteria ) )
                        )
                    ) c_occurrence 
                LEFT JOIN
                    `""" + os.environ["WORKSPACE_CDR"] + """.concept` c_standard_concept 
                        ON c_occurrence.condition_concept_id = c_standard_concept.concept_id"""

dataset_20098293_condition_df = pandas.read_gbq(
    dataset_20098293_condition_sql,
    dialect="standard",
    use_bqstorage_api=("BIGQUERY_STORAGE_API_ENABLED" in os.environ),
    progress_bar_type="tqdm_notebook")


# In[2]:


import pandas
import os

# This query represents dataset "Control Group" for domain "procedure" and was generated for All of Us Registered Tier Dataset v8
dataset_20098293_procedure_sql = """
    SELECT
        procedure.person_id,
        p_standard_concept.concept_name as standard_concept_name,
        procedure.procedure_datetime,
        p_source_concept.concept_name as source_concept_name 
    FROM
        ( SELECT
            * 
        FROM
            `""" + os.environ["WORKSPACE_CDR"] + """.procedure_occurrence` procedure 
        WHERE
            (
                procedure_concept_id IN (SELECT
                    DISTINCT c.concept_id 
                FROM
                    `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` c 
                JOIN
                    (SELECT
                        CAST(cr.id as string) AS id       
                    FROM
                        `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` cr       
                    WHERE
                        concept_id IN (4142956, 4251314, 4269232, 4296594)       
                        AND full_text LIKE '%_rank1]%'      ) a 
                        ON (c.path LIKE CONCAT('%.', a.id, '.%') 
                        OR c.path LIKE CONCAT('%.', a.id) 
                        OR c.path LIKE CONCAT(a.id, '.%') 
                        OR c.path = a.id) 
                WHERE
                    is_standard = 1 
                    AND is_selectable = 1) 
                OR  procedure_source_concept_id IN (SELECT
                    DISTINCT c.concept_id 
                FROM
                    `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` c 
                JOIN
                    (SELECT
                        CAST(cr.id as string) AS id       
                    FROM
                        `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` cr       
                    WHERE
                        concept_id IN (2109451, 2109452)       
                        AND full_text LIKE '%_rank1]%'      ) a 
                        ON (c.path LIKE CONCAT('%.', a.id, '.%') 
                        OR c.path LIKE CONCAT('%.', a.id) 
                        OR c.path LIKE CONCAT(a.id, '.%') 
                        OR c.path = a.id) 
                WHERE
                    is_standard = 0 
                    AND is_selectable = 1)
            )  
            AND (
                procedure.PERSON_ID IN (SELECT
                    distinct person_id  
                FROM
                    `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_person` cb_search_person  
                WHERE
                    cb_search_person.person_id IN (SELECT
                        person_id 
                    FROM
                        `""" + os.environ["WORKSPACE_CDR"] + """.person` p 
                    WHERE
                        sex_at_birth_concept_id IN (45878463) ) 
                    AND cb_search_person.person_id IN (SELECT
                        criteria.person_id 
                    FROM
                        (SELECT
                            DISTINCT person_id, entry_date, concept_id 
                        FROM
                            `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_all_events` 
                        WHERE
                            person_id IN (SELECT
                                person_id 
                            FROM
                                `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_all_events` 
                            WHERE
                                concept_id IN(SELECT
                                    DISTINCT c.concept_id 
                                FROM
                                    `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` c 
                                JOIN
                                    (SELECT
                                        CAST(cr.id as string) AS id       
                                    FROM
                                        `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` cr       
                                    WHERE
                                        concept_id IN (4251314, 4269232, 4142956, 4296594)       
                                        AND full_text LIKE '%_rank1]%'      ) a 
                                        ON (c.path LIKE CONCAT('%.', a.id, '.%') 
                                        OR c.path LIKE CONCAT('%.', a.id) 
                                        OR c.path LIKE CONCAT(a.id, '.%') 
                                        OR c.path = a.id) 
                                WHERE
                                    is_standard = 1 
                                    AND is_selectable = 1) 
                                AND is_standard = 1 
                            UNION
                            DISTINCT SELECT
                                person_id 
                            FROM
                                `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_all_events` 
                            WHERE
                                concept_id IN (2109452, 2109451) 
                                AND is_standard = 0 )) criteria ) 
                            AND cb_search_person.person_id NOT IN (SELECT
                                criteria.person_id 
                            FROM
                                (SELECT
                                    DISTINCT person_id, entry_date, concept_id 
                                FROM
                                    `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_all_events` 
                                WHERE
                                    (concept_id IN(SELECT
                                        DISTINCT c.concept_id 
                                    FROM
                                        `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` c 
                                    JOIN
                                        (SELECT
                                            CAST(cr.id as string) AS id       
                                        FROM
                                            `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` cr       
                                        WHERE
                                            concept_id IN (4195507, 4072148, 4176409, 4200841, 197033, 433527)       
                                            AND full_text LIKE '%_rank1]%'      ) a 
                                            ON (c.path LIKE CONCAT('%.', a.id, '.%') 
                                            OR c.path LIKE CONCAT('%.', a.id) 
                                            OR c.path LIKE CONCAT(a.id, '.%') 
                                            OR c.path = a.id) 
                                    WHERE
                                        is_standard = 1 
                                        AND is_selectable = 1) 
                                    AND is_standard = 1 )) criteria ) )
                        )
                    ) procedure 
                LEFT JOIN
                    `""" + os.environ["WORKSPACE_CDR"] + """.concept` p_standard_concept 
                        ON procedure.procedure_concept_id = p_standard_concept.concept_id 
                LEFT JOIN
                    `""" + os.environ["WORKSPACE_CDR"] + """.concept` p_source_concept 
                        ON procedure.procedure_source_concept_id = p_source_concept.concept_id"""

dataset_20098293_procedure_df = pandas.read_gbq(
    dataset_20098293_procedure_sql,
    dialect="standard",
    use_bqstorage_api=("BIGQUERY_STORAGE_API_ENABLED" in os.environ),
    progress_bar_type="tqdm_notebook")


# In[3]:


conditions = dataset_20098293_condition_df
laps = dataset_20098293_procedure_df


# In[4]:


import pandas as pd
import os

DATASET = os.environ["WORKSPACE_CDR"]

# Get date of birth for all person_ids in laps dataframe
dob_df = pd.read_gbq(f'''
SELECT 
    person_id,
    DATE(birth_datetime) as date_of_birth
FROM `{DATASET}.person`
WHERE person_id IN (
    SELECT DISTINCT person_id 
    FROM `{DATASET}.procedure_occurrence`
    WHERE person_id IN ({', '.join(map(str, laps['person_id'].unique()))})
)
''')


laps = laps.merge(dob_df, on='person_id', how='left')


# In[5]:


conditions=conditions.rename(columns={'condition_start_datetime':'condition_start_date', 'standard_concept_name':'condition'})


# In[6]:


laps=laps.rename(columns={'procedure_datetime':'procedure_date'})


# In[7]:


lap_dates = (laps.groupby("person_id", as_index=False)["procedure_date"].min())
person_dob = laps[['person_id', 'date_of_birth']].drop_duplicates()
lap_dates = lap_dates.merge(person_dob, on='person_id', how='left')


# In[8]:


# merge lap dates with conditions
conditions = conditions.merge(lap_dates, on="person_id", how="left")


# In[9]:


# ----- ONLY KEEP DATA PRIOR TO LAP DATE -----


# In[10]:


conditions = conditions[conditions["condition_start_date"] < conditions["procedure_date"]]


# In[11]:


# ----- GROUPING CONDITIONS -----


# In[12]:


abdominal_bloating = ['Abdominal bloating', 'Bloating symptom']

general_abdominal_pain = [
    'Abdominal pain', 'abdominal pain – cause unknown', 'Acute abdominal pain', 'Chronic abdominal pain', 
    'Functional abdominal pain syndrome', 'Generalized abdominal pain', 'Intractable abdominal pain', 
    'Nonspecific abdominal pain', 'Pain in abdominal region on palpation', 'Recurrent abdominal pain', 
    'Stomach ache', 'Visceral abdominal pain'
]

localized_abdominal_pain = [
    'Left sided abdominal pain', 'Left lower quadrant pain', 'Continuous abdominal pain of lower left quadrant', 
    'Left upper quadrant pain', 'Lower abdominal pain', 'Iliac fossa pain', 'Right lower quadrant pain', 
    'Right sided abdominal pain', 'Right upper quadrant pain', 'Periumbilical pain', 'Umbilical pain'
]

functional_GI_pain = ['Abdominal colic', 'Abdominal wind pain', 'Flatulence, eructation and gas pain']

epigastric_pain = ['Epigastric pain', 'Burning epigastric pain', 'Upper abdominal pain']

bladder_pain = [
    'Bladder pain', 'Chronic urinary bladder pain', 'Painful bladder spasm', 'Painful urging to urinate', 
    'Vesical tenesmus' 
]

ovarian_pain = ['Ovarian pain', 'Mittelschmerz']

uterus_cervix_pain = ['Pain of uterus', 'Pain of cervix', 'Painful uterine contractions', 
                      'Pain on movement of cervix']

dysmenorrhea = ['Dysmenorrhea', 'Primary dysmenorrhea', 'Secondary dysmenorrhea', 'Spasmodic dysmenorrhea']

pelvic_congestion_syndrome = ['Pelvic congestion syndrome']

general_back_pain = [
    'Backache', 'Acute back pain with sciatica', 'Backache with radiation', 'Chronic back pain', 
    'Chronic back pain greater than three months duration', 'Exacerbation of backache'
]

low_back_pain = [
    'Low back pain', 'Acute low back pain', 'Chronic low back pain', 'Intractable low back pain', 
    'Lumbago with sciatica', 'Low back pain co-occurrent with neuralgia of left sciatic nerve', 
    'Low back pain co-occurrent and due to bilateral sciatica', 'Lumbago co-occurrent with right-side sciatica', 
    'Lumbago-sciatica due to displacement of lumbar intervertebral disc', 'Lumbar segmental dysfunction', 
    'Mechanical low back pain', 'Myofascial low back pain', 'Pain in left lumbar region of back', 
    'Pain in lumbar region on palpation', 'Pain in lumbar spine', "Bertolotti's syndrome", 
    'Lumbar facet joint pain', 'Lumbar spine painful on movement', 'Myofascial pain syndrome of lumbar spine', 
    'Pain in right lumbar region of back', 'Postural low back pain', 'Lumbosacral nerve root pain', 
    'Myofascial pain syndrome of lower back', 'Pain in the coccyx', 'Sacral back pain', 'Pain in sacrum', 
    'Pelvic girdle pain'
]

thoracic_back_pain = [
    'Thoracic back pain', 'Acute thoracic back pain', 'Chronic thoracic back pain', 'Pain in thoracic spine', 
    'Myofascial pain syndrome of thoracic spine', 'Thoracic facet joint pain', 'Thoracic nerve root pain', 
    'Thoracic segmental dysfunction'
]

abnormal_uterine_bleeding = [
    'Abnormal uterine bleeding', 'Abnormal uterine bleeding unrelated to menstrual cycle'
]

allergic_rhinitis = [
    'Allergic rhinitis', 'Perennial allergic rhinitis', 'Perennial allergic rhinitis with seasonal variation', 
    'Seasonal allergic rhinitis'
]

anxiety = [
    'Anxiety disorder', 'Acute stress disorder', 'Anxiety disorder due to a general medical condition', 
    'Anxiety hyperventilation', 'Chronic stress disorder', 'Dream anxiety disorder', 
    'Generalized anxiety disorder', 'Mixed anxiety and depressive disorder', 'Panic disorder', 
    'Panic disorder without agoraphobia'
]

depression = [
    'Major depressive disorder', 'Major depression in remission', 'Major depression in full remission', 
    'Recurrent major depression in full remission', 'Major depression in partial remission', 
    'Recurrent major depression in partial remission', 
    'Recurrent major depressive disorder in partial remission co-occurrent with anxiety', 
    'Recurrent major depression in remission', 
    'Recurrent major depressive disorder co-occurrent with anxiety in full remission', 
    'Major depression with psychotic features', 'Severe major depression with psychotic features', 
    'Severe major depression, single episode, with psychotic features', 
    'Severe recurrent major depression with psychotic features', 
    'Severe recurrent major depression with psychotic features, mood-congruent', 
    'Major depression, melancholic type', 'Major depression, single episode', 
    'Chronic major depressive disorder, single episode', 'Major depression single episode, in partial remission', 
    'Major depressive disorder, single episode with postpartum onset', 'Mild major depression, single episode', 
    'Moderate major depression, single episode', 'Severe major depression, single episode', 
    'Single major depressive episode, severe, with psychosis', 
    'Severe major depression, single episode, without psychotic features', 
    'Single episode of major depression in full remission', 'Mild major depression', 'Minimal major depression', 
    'Moderate recurrent major depression', 'Moderately severe major depression', 'Recurrent major depression', 
    'Chronic recurrent major depressive disorder', 'Mild recurrent major depression', 
    'Moderately severe recurrent major depression', 'Recurrent major depressive disorder with atypical features', 
    'Recurrent major depressive disorder with melancholic features', 
    'Recurrent major depressive disorder with postpartum onset', 'Recurrent major depressive episodes', 
    'Recurrent major depressive episodes, mild', 'Recurrent major depressive episodes, moderate', 
    'Recurrent major depressive episodes, severe, with psychosis', 'Severe recurrent major depression', 
    'Recurrent severe major depressive disorder co-occurrent with anxiety', 
    'Severe recurrent major depression without psychotic features', 'Severe major depression' 
]

asthma = [
    'Asthma', 'Acute asthma', 'Allergic asthma', 'Severe persistent allergic asthma', 
    'Uncomplicated allergic asthma', 'Asthmatic bronchitis', 'Chronic asthmatic bronchitis', 
    'Cough variant asthma', 'Exercise-induced asthma', 'Intrinsic asthma', 'Late onset asthma', 'Mild asthma', 
    'Moderate asthma', 'Persistent asthma', 'Seasonal asthma', 'Severe asthma', 'Uncomplicated asthma' 
]

atopic_dermatitis = [
    'Atopic dermatitis', 'Adult atopic dermatitis', 'Atopic dermatitis due to animal dander', 
    'Atopic dermatitis of face', 'Atopic dermatitis of eyelid', 'Atopic dermatitis of scalp', 
    'Atopic neurodermatitis', "Besnier's prurigo", 'Chronic vesicular eczema of hands and feet', 
    'Acute-on-chronic vesicular eczema of hands and feet', 'Constitutional eczema of foot', 
    'Constitutional eczema of hands and feet', 'Acute-on-chronic vesicular eczema of hands and feet', 
    'Podopompholyx', 'Acute vesicular eczema of foot', 'Acute-on-chronic vesicular eczema of hands and feet', 
    'Chronic podopompholyx', 'Acute-on-chronic vesicular eczema of hands and feet', 
    'Constitutional eczema of hand', 'Acute atopic dermatitis of hand', 'Acute vesicular eczema of hand', 
    'Acute-on-chronic vesicular eczema of hands and feet', 'Constitutional eczema of hands and feet', 
    'Acute-on-chronic vesicular eczema of hands and feet', 'Vesicular hand eczema', 
    'Acute vesicular eczema of hand', 'Acute-on-chronic vesicular eczema of hands and feet', 
    'Flexural atopic dermatitis', 'Impetiginized atopic dermatitis'
]

celiac_disease = ['Celiac disease', 'Adult form of celiac disease']

fatigue = ['Chronic fatigue syndrome', 'Fatigue', 'Tired']

insomnia = ['Chronic insomnia']

chronic_interstitial_cystitis = [
    'Chronic interstitial cystitis', 'Chronic ulcerating interstitial cystitis', 
    'Hematuria co-occurrent and due to chronic interstitial cystitis'
]

chronic_pain = [
    'Chronic pain syndrome', 'Complex regional pain syndrome', 'Complex regional pain syndrome of lower limb', 
    'Complex regional pain syndrome of upper limb', 'Complex regional pain syndrome type I', 
    'Complex regional pain syndrome, type II', 'Primary chronic pain'
]

pelvic_pain = [
    'Chronic pelvic pain of female', 'Suprapubic pain', 'Pain in pelvis', 'Acute pelvic pain', 
    'Acute pain in female pelvis', 'Inguinal pain', 'Left inguinal pain', 'Right inguinal pain', 
    'Bilateral pain of inguinal region', 'Pain in female pelvis', 'Cyclic pelvic pain', 'Myalgia/myositis - pelvis/thigh', 
    'Myalgia of pelvic floor'
]

anorectal_pain = [
    'Anorectal pain', 'Anal pain', 'Chronic idiopathic anal pain', 'Painful spasm of anus', 'Tenesmus – anal', 
    'Rectal pain', 'Painful rectal bleeding', 'Rectal tenesmus', 'Perineal pain', 'Pain in female perineum'
]

chronic_UTIs = [
    'Chronic urinary tract infection', 'Chronic lower urinary tract infection', 'Recurrent infective cystitis', 
    'Chronic pyelonephritis', 'Chronic obstructive pyelonephritis', 
    'Chronic pyelonephritis with medullary necrosis', 'Chronic pyelonephritis without medullary necrosis', 
    'Non-obstructive reflux-associated chronic pyelonephritis', 'Recurrent urinary tract infection' 
]

chronic_constipation = [
    'Chronic constipation', 'Chronic constipation without overflow', 'Chronic idiopathic constipation', 
    'Constipation by outlet obstruction', 'Constipation due to pelvic floor outlet obstruction', 
    'Slow transit constipation'
]

irritable_bowel_syndrome = [
    'Irritable bowel syndrome', 'Irritable bowel syndrome characterized by alternating bowel habit', 
    'Irritable bowel syndrome characterized by constipation', 'Irritable bowel syndrome with diarrhea'
]

cyst_of_ovary = [
    'Cyst of ovary', 'Benign cyst of ovary', 'Chocolate cyst of ovary', 'Complex ovarian cyst', 
    'Complex cyst of left ovary', 'Bilateral complex ovarian cyst', 'Complex cyst of right ovary', 
    'Cyst of left ovary', 'Cyst of corpus luteum of left ovary', 'Follicular cyst of left ovary', 
    'Cyst of bilateral ovaries', 'Cyst of right ovary', 'Complex cyst of right ovary', 'Cyst of bilateral ovaries', 
    'Cyst of corpus luteum of right ovary', 'Follicular cyst of right ovary', 'Embryonic cyst of ovary', 
    'Functional cyst of ovary', 'Corpus luteum cyst', 'Cyst of corpus luteum of left ovary', 
    'Cyst of corpus luteum of right ovary', 'Follicular cyst of ovary', 'Hemorrhagic cyst of ovary', 
    'Ruptured cyst of ovary', 'Rupture of corpus luteum cyst'
]

polycystitc_ovary_syndrome = [
    'Polycystic ovary syndrome', 'Polycystic ovary syndrome of left ovary', 
    'Polycystic ovary syndrome of right ovary', 'Polycystic ovary syndrome of bilateral ovaries', 
    'Polycystic ovary', 'Polycystic left ovary', 'Polycystic right ovary', 'Polycystic bilateral ovaries'
]

type_I_diabetes = [
    'Type 1 diabetes mellitus without complication', 'Type 1 diabetes mellitus', 
    'Diabetes mellitus type 1 without retinopathy', 'Insulin dependent diabetes mellitus type 1A', 
    'Insulin dependent diabetes mellitus type 1B', 'Latent autoimmune diabetes mellitus in adult', 
    'Type 1 diabetes mellitus maturity onset', 'Type 1 diabetes mellitus with ulcer'
]

type_II_diabetes = [
    'Type 2 diabetes mellitus without complication', 'Diabetes mellitus type 2 without retinopathy', 
    'Type 2 diabetes mellitus', 'Insulin treated type 2 diabetes mellitus', 'Type 2 diabetes mellitus in nonobese', 
    'Type 2 diabetes mellitus in obese', 'Type 2 diabetes mellitus with ulcer', 
    'Type 2 diabetes mellitus without complication', 'Diabetes mellitus type 2 without retinopathy', 
    'Type II diabetes mellitus in remission'
]

gestational_diabetes = [
    'Gestational diabetes mellitus', 'Gestational diabetes mellitus class A-1', 
    'Gestational diabetes mellitus class A-2', 'Gestational diabetes mellitus complicating pregnancy', 
    'Gestational diabetes mellitus in childbirth', 'Postpartum gestational diabetes mellitus', 
    'Diabetes mellitus during pregnancy, childbirth and the puerperium'
]

chronic_diarrhea = [
    'Diarrheal disorder', 'Chronic diarrhea', 'Inflammatory diarrhea'
]

general_disorder_of_menstruation = [
    'Disorder of menstruation', 'Retained menstruation', 'Retrograde menstruation', 
    'Suppression of menstruation'
]

dyspareunia = [
    'Dyspareunia', 'Deep pain on intercourse', 'Female deep pain on intercourse', 
    'Non-psychogenic dyspareunia', 'Dyspareunia due to non-psychogenic cause in the female', 
    'Pain in female genitalia on intercourse', 'Pain on penetration', 'Superficial pain on intercourse'
]

hypertension = [
    'Essential hypertension', 'Benign essential hypertension', 'High-renin essential hypertension', 
    'Labile essential hypertension', 'Low-renin essential hypertension', 'Malignant essential hypertension', 
    'Systolic essential hypertension'
]

infertility = [
    'Female infertility', 'Female infertility - cervical/vaginal', 
    'Female infertility associated with anovulation', 'Female infertility due to diminished ovarian reserve', 
    'Female infertility due to ovulatory disorder', 'Female infertility due to oligo-ovulation', 
    'Female infertility of anovulatory origin', 'Luteal phase defect', 'Primary anovulatory infertility', 
    'Female infertility of cervical origin', 'Primary cervical infertility', 
    'Female infertility of pituitary - hypothalamic origin', 'Female infertility of tubal origin', 
    'Female infertility due to occlusion of fallopian tube', 'Secondary tubal infertility', 
    'Female infertility of uterine origin', 'Female infertility of vaginal origin', 
    'Primary female infertility', 'Secondary female infertility'
]

pelvic_inflammatory_disease = [
    'Female pelvic inflammatory disease', 'Acute pelvic inflammatory disease', 'Acute gonococcal cervicitis', 
    'Acute gonococcal endometritis', 'Acute gonococcal salpingitis', 'Pyosalpinx', 
    'Chronic pelvic inflammatory disease', 'Chronic gonococcal cervicitis', 'Chronic gonococcal salpingitis', 
    'Female gonococcal pelvic inflammatory disease', 'Gonococcal cervicitis', 'Gonococcal endometritis', 
    'Gonococcal salpingitis', 'Gonococcal vulvovaginitis'
]

recurrent_infective_vaginitis = ['Recurrent candidiasis of vagina']

fibromyalgia = ['Fibromyalgia', 'Primary fibromyalgia syndrome']

light_menstrual_bleeding = [
    'Hypomenorrhea', 'Oligomenorrhea', 'Light and infrequent menstruation', 
    'Primary oligomenorrhea', 'Secondary oligomenorrhea'
]

heavy_menstrual_bleeding = [
    'Menorrhagia', 'Excessive and frequent menstruation', 'Excessive menstruation with irregular cycle', 
    'Menometrorrhagia', 'Polymenorrhea'
]

irregular_menstrual_bleeding = [
    'Abnormal menstrual cycle', 'Anovular menstruation', 'Mid-cycle bleeding', 
    'Intermenstrual bleeding – irregular', 'Break-through bleeding', 'Intermenstrual heavy bleeding', 
    'Ovulation bleeding', 'Menstrual spotting'
]

amenorrhea = ['Anovulatory amenorrhea', 'Secondary amenorrhea']

irregular_menstrual_cycle = ['Irregular periods']

GERD = [
    'Gastroesophageal reflux disease', 'Gastro-esophageal reflux disease with ulceration', 
    'Gastroesophageal reflux disease with apnea', 'Gastroesophageal reflux disease with hiatal hernia', 
    'Gastroesophageal reflux disease without esophagitis', 'Non-erosive gastro-esophageal reflux disease'
]

hashimoto = ['Hashimoto thyroiditis', 'Hyperthyroidism with Hashimoto disease', 'Autoimmune hypothyroidism']

hyperlipidemia_cholesterol = [
    'Hypercholesterolemia', 'Primary hypercholesterolemia', 'Familial hypercholesterolemia',  
    'Pure hypercholesterolemia' 
]

hyperlipidemia_triglycerides = [
    'Hypertriglyceridemia', 'Primary hypertriglyceridemia','Familial hypertriglyceridemia'
]

hyperthyroidism = [
    'Hyperthyroidism', 'Iodine-induced hyperthyroidism', 'Subclinical hyperthyroidism'
]

hypothyroidism = [
    'Hypothyroidism', 'Acquired hypothyroidism', 'Hypothyroidism due to thyroiditis', 
    'Idiopathic atrophic hypothyroidism', 'Iodine hypothyroidism', 
    'Subclinical iodine deficiency hypothyroidism', 'Central hypothyroidism', 
    'Thyroid hormone responsiveness defect', 'Myxedema', 'Adult myxedema', 
    'Primary hypothyroidism', 'Secondary hypothyroidism', 'Severe hypothyroidism', 
    'Subclinical hypothyroidism'
]

inflammatory_bowel_disease = [
    'Inflammatory bowel disease', "Abscess of intestine co-occurrent and due to Crohn's disease", 
    "Abscess of intestine co-occurrent and due to Crohn's disease of large intestine", 
    "Abscess of intestine co-occurrent and due to Crohn's disease of small and large intestine", 
    "Abscess of intestine co-occurrent and due to Crohn's disease of small intestine", 
    'Crohn disease of anal canal', "Crohn's disease of intestine", "Crohn's disease of large bowel", 
    "Crohn's disease of colon", "Crohn's disease of rectum", "Crohn's disease of small AND large intestines", 
    "Crohn's disease of small intestine", "Crohn's disease of duodenum", "Crohn's disease of ileum", 
    "Crohn's disease of terminal ileum", "Exacerbation of Crohn's disease of small intestine"
]

iron_deficiency_anemia = [
    'Iron deficiency anemia', 'Acquired iron deficiency anemia due to decreased absorption', 
    'Iron deficiency anemia due to blood loss', 'Iron deficiency anemia due to dietary causes', 
    'Iron deficiency anemia secondary to inadequate dietary iron intake', 
    'Iron-refractory iron deficiency anemia'
]

ischemic_heart_disease = [
    'Ischemic heart disease', 'Angina pectoris', 'Myocardial infarction', 'Acute coronary syndrome',
    'Myocardial ischemia', 'Coronary microvascular dysfunction'  
]

ovarian_cancer = [
    'Malignant tumor of ovary', 'Malignant epithelial tumor of ovary', 'Clear cell adenocarcinoma of ovary', 
    'Cystadenocarcinoma of ovary', 'Mucinous cystadenocarcinoma of ovary', 'Endometrioid carcinoma ovary', 
    'Right ovarian primary endometrioid carcinoma', 'Malignant germ cell tumor of ovary', 
    'Malignant immature teratoma of ovary', 'Primary malignant neoplasm of ovary', 
    'Primary high grade serous adenocarcinoma of ovary', 'Primary low grade serous adenocarcinoma of ovary', 
    'Primary malignant neoplasm of left ovary', 'Primary malignant neoplasm of both ovaries', 
    'Primary malignant neoplasm of right ovary', 'Secondary malignant neoplasm of ovary', 
    'Secondary malignant neoplasm of left ovary', 'Bilateral secondary malignant neoplasm of ovaries', 
    'Secondary malignant neoplasm of right ovary', 'Serous cystadenoma borderline malignancy of ovary'
]

mast_cell_activation_syndrome = [
    'Mast cell activation syndrome', 'Cutaneous mastocytosis', 'Telangiectasia macularis eruptiva perstans', 
    'Urticaria pigmentosa', 'Idiopathic anaphylaxis', 'Idiopathic mast cell activation syndrome'
]

metabolic_syndrome = ['Metabolic syndrome X']

headache_migraine = [
    'Migraine', 'Acute migraine', 'Acute confusional migraine', 'Allergic migraine', 
    'Chronic mixed headache syndrome', 'Complicated migraine', 'Menstrual migraine', 
    'Intractable menstrual migraine', 'Intractable menstrual status migrainosus', 
    'Menstrual status migrainosus', 'Migraine variants', 'Migraine variant with headache', 
    'Migraine variants, not intractable', 'Refractory migraine variants', 
    'Migraine with aura', 'Basilar migraine', 'Hemiplegic migraine', 
    'Intractable hemiplegic migraine', 'Migraine aura without headache', 
    'Migraine with persistent visual aura', 'Migraine with typical aura', 'Ophthalmic migraine', 
    'Intractable ophthalmic migraine', 'Ophthalmic status migrainosus', 'Refractory migraine with aura', 
    'Intractable hemiplegic status migrainosus', 'Chronic tension-type headache', 
    'Intractable chronic tension headache'
]

multiple_sclerosis = [
    'Multiple sclerosis', 'Acute relapsing multiple sclerosis', 'Benign multiple sclerosis', 
    'Exacerbation of multiple sclerosis', 'Progressive multiple sclerosis', 
    'Primary progressive multiple sclerosis', 'Progressive relapsing multiple sclerosis', 
    'Secondary progressive multiple sclerosis', 'Relapsing remitting multiple sclerosis'
]

obesity = [
    'Obesity', 'Adult-onset obesity', 'Childhood obesity', 'Drug-induced obesity', 'Lifelong obesity', 
    'Morbid obesity', 'Extreme obesity with alveolar hypoventilation', 'Obesity by contributing factors', 
    'Constitutional obesity', 'Obesity by fat distribution pattern', 'Central obesity', 'Android obesity', 
    'Generalized obesity', 'Localized adiposity', 'Obesity caused by energy imbalance', 'Severe obesity', 
    'Simple obesity'
]

overactive_bladder = [
    'Overactive bladder', 'Detrusor overactivity', 'Idiopathic detrusor overactivity', 
    'Neurogenic detrusor overactivity', 'Overactive bladder due to prolapse of female genital organ'
]

gen_pain_fem_genitalia = [
    'Pain in female genitalia', 'Vaginal pain', 'Vulval pain', 'Chronic vaginal pain', 'Vulvovaginal pain', 
    'Painful clitoral erection', 'Vulvodynia', 'Essential vulvodynia', 'Idiopathic vulvodynia'
]

pelvic_floor_dysfunction = [
    'Pelvic floor dysfunction', 'Female pelvic floor dysfunction'
]

pmdd = ['Premenstrual dysphoric disorder']

pms = ['Premenstrual tension syndrome']

psoriasis = [
    'Psoriasis', 'Flexural psoriasis', 'Generalized psoriasis', 'Guttate psoriasis', 'Impetigo herpetiformis', 
    'Plaque psoriasis', 'Psoriasis of anogenital region', 'Psoriasis of vulva', 'Psoriasis of nail', 
    'Psoriasis of scalp', 'Psoriasis palmaris', 'Psoriasis vulgaris', 
    'Psoriasis with arthropathy', 'Arthritis mutilans', 'Psoriatic arthritis mutilans', 
    'Psoriasis with eczema', 'Psoriatic arthritis', 
    'Psoriatic arthritis with distal interphalangeal joint involvement', 
    'Psoriatic arthritis with spine involvement', 'Pustular psoriasis', 'Generalized pustular psoriasis', 
    'Localized pustular psoriasis', 'Acrodermatitis continua of Hallopeau', 
    'Pustular psoriasis of palm of hand', 
    'Pustular psoriasis of palms and soles', 'Pustular psoriasis of sole of foot', 'Seborrheic psoriasis'
]

rheumatoid_arthritis = [
    'Rheumatoid arthritis', 'Extra-articular rheumatoid process', "Felty's syndrome", 'Rheumatoid carditis', 
    'Rheumatoid lung disease', 'Rheumatoid nodule', 'Rheumatoid osteoperiostitis', 'Rheumatoid vasculitis', 
    'Rheumatoid nodulosis', 'Subcutaneous rheumatoid nodule', 
    'Rheumatoid nodule of subcutaneous tissue of right hand', 'Rheumatoid arteritis', 
    'Rheumatoid aortitis', 'Systemic rheumatoid vasculitis', 'Flare of rheumatoid arthritis', 
    'Rheumatoid arthritis - ankle and/or foot', 'Rheumatoid arthritis - hand joint', 
    'Rheumatoid arthritis of elbow', 'Rheumatoid arthritis of hip', 
    'Rheumatoid arthritis of joint of spine', 'Rheumatoid arthritis of knee', 
    'Rheumatoid arthritis of multiple joints', 'Rheumatoid arthritis of shoulder', 
    'Rheumatoid arthritis of wrist', 'Rheumatoid factor positive rheumatoid arthritis', 
    'Seronegative rheumatoid arthritis', 'Seropositive rheumatoid arthritis'
]

sjogrens_syndrome = ["Sjogren’s syndrome"]

SLE = [
    'Systemic lupus erythematosus', 'Acute systemic lupus erythematosus', 
    'Lung disease with systemic lupus erythematosus', 'Lupus hepatitis', 
    'Nephrosis co-occurrent and due to systemic lupus erythematosus', 
    'Nephropathy co-occurrent and due to systemic lupus erythematosus', 
    'SLE glomerulonephritis syndrome', 'SLE glomerulonephritis syndrome, WHO class I', 
    'SLE glomerulonephritis syndrome, WHO class III', 'SLE glomerulonephritis syndrome, WHO class IV', 
    'SLE glomerulonephritis syndrome, WHO class V', 'SLE glomerulonephritis syndrome, WHO class VI', 
    'Pericarditis secondary to systemic lupus erythematosus', 
    'Systemic lupus erythematosus with organ/system involvement', 'Lupus disease of the lung', 
    'Lupus panniculitis', 'Nonbacterial verrucal endocardiosis', 'Systemic lupus erythematosus encephalitis', 
    'Systemic lupus erythematosus with pericarditis'
]

TMJ = [
    'Temporomandibular joint disorder', 'Adhesions of temporomandibular joint', 
    'Ankylosis of temporomandibular joint', 'Arthralgia of temporomandibular joint', 
    'Arthritis of temporomandibular joint', 'Articular disc disorder of temporomandibular joint', 
    'Degenerative arthritis of temporomandibular joint', 'Derangement of temporomandibular joint', 
    'Left temporomandibular joint disorder', 'Right temporomendibular joint disorder', 
    'Temporomandibular joint capsulitis', 'Temporomandibular joint-pain-dysfunction syndrome'
]

urinary_incontinence = [
    'Urinary incontinence', 'Double incontinence', 'Intermittent urinary incontinence', 
    'Genuine stress incontinence', 'Female stress incontinence', 'Mixed urinary incontinence', 
    'Primary stress incontinence', 'Nocturnal enuresis', 'Primary nocturnal enuresis', 
    'Secondary nocturnal enuresis', 'Overflow incontinence of urine', 
    'Post-micturition incontinence', 'Postural urinary incontinence', 
    'Urge incontinence of urine', 'Total urinary incontinence', 
    'Urinary incontinence due to urethral sphincter incompetence', 
    'Urinary incontinence of non-organic origin', 'Functional urinary incontinence'
]

adenomyosis = ['Uterine adenomyosis']

vitaminD_deficiency = ['Vitamin D deficiency', 'Deficiency of vitamin D2', 'Deficiency of vitamin D3']

ehlers_danlos = ['Ehlers-Danlos syndrome', 'Ehlers-Danlos syndrome classic type', 'Ehlers-Danlos syndrome, type 1',
                'Ehlers-Danlos syndrome, familial joint laxity type', 
                 'Ehlers-Danlos syndrome, procollagen proteinase deficient', 'Ehlers-Danlos syndrome, type 3',
                'Ehlers-Danlos syndrome, type 4', 'Ehlers-Danlos and osteogenesis imperfecta syndrome']

condition_variable_names = [
    'abdominal_bloating', 'general_abdominal_pain', 'localized_abdominal_pain', 
    'functional_GI_pain', 'epigastric_pain', 'bladder_pain', 'ovarian_pain',
    'uterus_cervix_pain', 'dysmenorrhea', 'pelvic_congestion_syndrome',
    'general_back_pain', 'low_back_pain', 'thoracic_back_pain',
    'abnormal_uterine_bleeding', 'allergic_rhinitis', 'anxiety', 'depression',
    'asthma', 'atopic_dermatitis', 'celiac_disease', 'fatigue', 'insomnia',
    'chronic_interstitial_cystitis', 'chronic_pain', 'pelvic_pain', 'anorectal_pain',
    'chronic_UTIs', 'chronic_constipation', 'irritable_bowel_syndrome', 'cyst_of_ovary',
    'polycystitc_ovary_syndrome', 'type_I_diabetes', 'type_II_diabetes', 'gestational_diabetes',
    'chronic_diarrhea', 'general_disorder_of_menstruation', 'dyspareunia', 'hypertension',
    'infertility', 'pelvic_inflammatory_disease', 'recurrent_infective_vaginitis',
    'fibromyalgia', 'light_menstrual_bleeding', 'heavy_menstrual_bleeding',
    'irregular_menstrual_bleeding', 'amenorrhea', 'irregular_menstrual_cycle', 'GERD',
    'hashimoto', 'hyperlipidemia_cholesterol', 'hyperlipidemia_triglycerides',
    'hyperthyroidism', 'hypothyroidism', 'inflammatory_bowel_disease', 'iron_deficiency_anemia',
    'ischemic_heart_disease', 'ovarian_cancer', 'mast_cell_activation_syndrome',
    'metabolic_syndrome', 'headache_migraine', 'multiple_sclerosis', 'obesity',
    'overactive_bladder', 'gen_pain_fem_genitalia', 'pelvic_floor_dysfunction', 'pmdd',
    'pms', 'psoriasis', 'rheumatoid_arthritis', 'sjogrens_syndrome', 'SLE', 'TMJ',
    'urinary_incontinence', 'adenomyosis', 'vitaminD_deficiency', 'ehlers_danlos'
]


condition_mapping = {}
for var_name in condition_variable_names:
    var_value = eval(var_name)  
    for code in var_value:
        condition_mapping[code] = var_name

print(f"Total condition codes in mapping: {len(condition_mapping)}")

# Apply to dataframe
mask = conditions['condition'].isin(condition_mapping.keys())
conditions_filtered = conditions[mask].copy()
conditions_filtered['condition_category'] = conditions_filtered['condition'].map(condition_mapping)

print(f"Original rows: {len(conditions)}")
print(f"Filtered rows: {len(conditions_filtered)}")
print(f"Reduced to {conditions_filtered['condition_category'].nunique()} condition categories")


# In[14]:


# make new Age variable for age at procedure date 
conditions_filtered['procedure_date'] = pd.to_datetime(conditions_filtered['procedure_date']).dt.tz_localize(None)
conditions_filtered['date_of_birth'] = pd.to_datetime(conditions_filtered['date_of_birth']).dt.tz_localize(None)
conditions_filtered['Age'] = ((conditions_filtered['procedure_date'] - conditions_filtered['date_of_birth']).dt.days / 365.25).astype(int)


# In[15]:


# new conditions df with only relevant vars 
ctrl_conditions = conditions_filtered[['person_id', 'Age', 'condition_category']].copy()


# In[16]:


# age distribution in conditions 
ctrl_conditions[['person_id', 'Age']].drop_duplicates()['Age'].hist(bins=30)


# In[17]:


# rename column
ctrl_conditions = ctrl_conditions.rename(columns={'condition_category': 'Condition'})


# In[18]:


# ---------- CONVERTING TO WIDE & DUMMY CODING ----------


# In[19]:


# create df for binary conditions
import pandas as pd
conditions_binary = pd.crosstab(
    index=ctrl_conditions['person_id'], 
    columns=ctrl_conditions['Condition']
).reset_index()


# In[20]:


# 1 = presence, 0 = absence
condition_cols = [col for col in conditions_binary.columns if col != 'person_id']
conditions_binary[condition_cols] = (conditions_binary[condition_cols] > 0).astype(int)


# In[21]:


# add age back
age = ctrl_conditions[['person_id', 'Age']].drop_duplicates()
conditions_binary = conditions_binary.merge(age, on='person_id', how='left')


# In[22]:


# add endo column 
ctrl_df = conditions_binary
ctrl_df['endometriosis']=0


# In[23]:


print(f"Total participants: {len(ctrl_df)}")


# In[24]:


# ------------------ CASE DATA IMPORT ---------------------------------------


# In[25]:


import pandas
import os

# This query represents dataset "Case Data" for domain "condition" and was generated for All of Us Registered Tier Dataset v8
dataset_62920061_condition_sql = """
    SELECT
        c_occurrence.person_id,
        c_standard_concept.concept_name as standard_concept_name,
        c_occurrence.condition_start_datetime 
    FROM
        ( SELECT
            * 
        FROM
            `""" + os.environ["WORKSPACE_CDR"] + """.condition_occurrence` c_occurrence 
        WHERE
            (
                condition_concept_id IN (SELECT
                    DISTINCT c.concept_id 
                FROM
                    `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` c 
                JOIN
                    (SELECT
                        CAST(cr.id as string) AS id       
                    FROM
                        `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` cr       
                    WHERE
                        concept_id IN (133834, 134736, 135215, 140168, 140673, 194133, 194696, 194992, 196523, 197236, 197610, 197672, 197684, 199067, 200219, 201820, 201909, 24134, 254443, 257007, 257628, 27674, 317009, 318736, 318800, 320128, 37110488, 37205049, 37206607, 37309640, 374919, 377853, 4012198, 4023572, 40319772, 4034006, 40405599, 40443308, 4046660, 4047650, 4056621, 4056622, 4074815, 4078455, 4095940, 4142479, 4147829, 4152280, 4181351, 4185932, 4223659, 4242733, 4302555, 432738, 432867, 433736, 436070, 436659, 436940, 439080, 439081, 440704, 442077, 443431, 45757810, 46272830, 74396, 75576, 75860, 75863, 79145, 80809)       
                        AND full_text LIKE '%_rank1]%'      ) a 
                        ON (c.path LIKE CONCAT('%.', a.id, '.%') 
                        OR c.path LIKE CONCAT('%.', a.id) 
                        OR c.path LIKE CONCAT(a.id, '.%') 
                        OR c.path = a.id) 
                WHERE
                    is_standard = 1 
                    AND is_selectable = 1)
            )  
            AND (
                c_occurrence.PERSON_ID IN (SELECT
                    distinct person_id  
                FROM
                    `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_person` cb_search_person  
                WHERE
                    cb_search_person.person_id IN (SELECT
                        criteria.person_id 
                    FROM
                        (SELECT
                            DISTINCT person_id, entry_date, concept_id 
                        FROM
                            `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_all_events` 
                        WHERE
                            (concept_id IN(SELECT
                                DISTINCT c.concept_id 
                            FROM
                                `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` c 
                            JOIN
                                (SELECT
                                    CAST(cr.id as string) AS id       
                                FROM
                                    `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` cr       
                                WHERE
                                    concept_id IN (4072148, 4195507, 4176409, 4200841, 197033, 433527)       
                                    AND full_text LIKE '%_rank1]%'      ) a 
                                    ON (c.path LIKE CONCAT('%.', a.id, '.%') 
                                    OR c.path LIKE CONCAT('%.', a.id) 
                                    OR c.path LIKE CONCAT(a.id, '.%') 
                                    OR c.path = a.id) 
                            WHERE
                                is_standard = 1 
                                AND is_selectable = 1) 
                            AND is_standard = 1 )) criteria ) 
                    AND cb_search_person.person_id IN (SELECT
                        criteria.person_id 
                    FROM
                        (SELECT
                            DISTINCT person_id, entry_date, concept_id 
                        FROM
                            `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_all_events` 
                        WHERE
                            person_id IN (SELECT
                                person_id 
                            FROM
                                `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_all_events` 
                            WHERE
                                concept_id IN(SELECT
                                    DISTINCT c.concept_id 
                                FROM
                                    `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` c 
                                JOIN
                                    (SELECT
                                        CAST(cr.id as string) AS id       
                                    FROM
                                        `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` cr       
                                    WHERE
                                        concept_id IN (4032749, 4294805, 4251314, 4269232, 40480864, 4140385, 4102643, 4142956, 4296594, 4127887, 4171198, 4319321)       
                                        AND full_text LIKE '%_rank1]%'      ) a 
                                        ON (c.path LIKE CONCAT('%.', a.id, '.%') 
                                        OR c.path LIKE CONCAT('%.', a.id) 
                                        OR c.path LIKE CONCAT(a.id, '.%') 
                                        OR c.path = a.id) 
                                WHERE
                                    is_standard = 1 
                                    AND is_selectable = 1) 
                                AND is_standard = 1 
                            UNION
                            DISTINCT SELECT
                                person_id 
                            FROM
                                `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_all_events` 
                            WHERE
                                concept_id IN (2110241, 2110240, 2109452, 2109451) 
                                AND is_standard = 0 )) criteria ) 
                            AND cb_search_person.person_id IN (SELECT
                                person_id 
                            FROM
                                `""" + os.environ["WORKSPACE_CDR"] + """.person` p 
                            WHERE
                                sex_at_birth_concept_id IN (45878463) ) )
                        )
                    ) c_occurrence 
                LEFT JOIN
                    `""" + os.environ["WORKSPACE_CDR"] + """.concept` c_standard_concept 
                        ON c_occurrence.condition_concept_id = c_standard_concept.concept_id"""

dataset_62920061_condition_df = pandas.read_gbq(
    dataset_62920061_condition_sql,
    dialect="standard",
    use_bqstorage_api=("BIGQUERY_STORAGE_API_ENABLED" in os.environ),
    progress_bar_type="tqdm_notebook")


# In[26]:


import pandas
import os

# This query represents dataset "Case Data" for domain "condition" and was generated for All of Us Registered Tier Dataset v8
dataset_59028894_condition_sql = """
    SELECT
        c_occurrence.person_id,
        c_standard_concept.concept_name as standard_concept_name,
        c_occurrence.condition_start_datetime 
    FROM
        ( SELECT
            * 
        FROM
            `""" + os.environ["WORKSPACE_CDR"] + """.condition_occurrence` c_occurrence 
        WHERE
            (
                condition_concept_id IN (SELECT
                    DISTINCT c.concept_id 
                FROM
                    `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` c 
                JOIN
                    (SELECT
                        CAST(cr.id as string) AS id       
                    FROM
                        `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` cr       
                    WHERE
                        concept_id IN (139882, 194420, 194421, 197033, 199881, 200461, 36713394, 37110261, 37110262, 37117191, 37209188, 37209399, 37209400, 4034016, 4072148, 4132140, 4146995, 4176409, 4195507, 4200841, 4211992, 4260818, 4272614, 4276944, 4317964, 433527, 608874, 608875)       
                        AND full_text LIKE '%_rank1]%'      ) a 
                        ON (c.path LIKE CONCAT('%.', a.id, '.%') 
                        OR c.path LIKE CONCAT('%.', a.id) 
                        OR c.path LIKE CONCAT(a.id, '.%') 
                        OR c.path = a.id) 
                WHERE
                    is_standard = 1 
                    AND is_selectable = 1)
            )  
            AND (
                c_occurrence.PERSON_ID IN (SELECT
                    distinct person_id  
                FROM
                    `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_person` cb_search_person  
                WHERE
                    cb_search_person.person_id IN (SELECT
                        criteria.person_id 
                    FROM
                        (SELECT
                            DISTINCT person_id, entry_date, concept_id 
                        FROM
                            `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_all_events` 
                        WHERE
                            (concept_id IN(SELECT
                                DISTINCT c.concept_id 
                            FROM
                                `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` c 
                            JOIN
                                (SELECT
                                    CAST(cr.id as string) AS id       
                                FROM
                                    `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` cr       
                                WHERE
                                    concept_id IN (4072148, 4195507, 4176409, 4200841, 197033, 433527)       
                                    AND full_text LIKE '%_rank1]%'      ) a 
                                    ON (c.path LIKE CONCAT('%.', a.id, '.%') 
                                    OR c.path LIKE CONCAT('%.', a.id) 
                                    OR c.path LIKE CONCAT(a.id, '.%') 
                                    OR c.path = a.id) 
                            WHERE
                                is_standard = 1 
                                AND is_selectable = 1) 
                            AND is_standard = 1 )) criteria ) 
                    AND cb_search_person.person_id IN (SELECT
                        criteria.person_id 
                    FROM
                        (SELECT
                            DISTINCT person_id, entry_date, concept_id 
                        FROM
                            `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_all_events` 
                        WHERE
                            person_id IN (SELECT
                                person_id 
                            FROM
                                `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_all_events` 
                            WHERE
                                concept_id IN(SELECT
                                    DISTINCT c.concept_id 
                                FROM
                                    `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` c 
                                JOIN
                                    (SELECT
                                        CAST(cr.id as string) AS id       
                                    FROM
                                        `""" + os.environ["WORKSPACE_CDR"] + """.cb_criteria` cr       
                                    WHERE
                                        concept_id IN (4032749, 4294805, 4251314, 4269232, 40480864, 4140385, 4102643, 4142956, 4296594, 4127887, 4171198, 4319321)       
                                        AND full_text LIKE '%_rank1]%'      ) a 
                                        ON (c.path LIKE CONCAT('%.', a.id, '.%') 
                                        OR c.path LIKE CONCAT('%.', a.id) 
                                        OR c.path LIKE CONCAT(a.id, '.%') 
                                        OR c.path = a.id) 
                                WHERE
                                    is_standard = 1 
                                    AND is_selectable = 1) 
                                AND is_standard = 1 
                            UNION
                            DISTINCT SELECT
                                person_id 
                            FROM
                                `""" + os.environ["WORKSPACE_CDR"] + """.cb_search_all_events` 
                            WHERE
                                concept_id IN (2110241, 2110240, 2109452, 2109451) 
                                AND is_standard = 0 )) criteria ) 
                            AND cb_search_person.person_id IN (SELECT
                                person_id 
                            FROM
                                `""" + os.environ["WORKSPACE_CDR"] + """.person` p 
                            WHERE
                                sex_at_birth_concept_id IN (45878463) ) )
                        )
                    ) c_occurrence 
                LEFT JOIN
                    `""" + os.environ["WORKSPACE_CDR"] + """.concept` c_standard_concept 
                        ON c_occurrence.condition_concept_id = c_standard_concept.concept_id"""

dataset_59028894_condition_df = pandas.read_gbq(
    dataset_59028894_condition_sql,
    dialect="standard",
    use_bqstorage_api=("BIGQUERY_STORAGE_API_ENABLED" in os.environ),
    progress_bar_type="tqdm_notebook")



# In[27]:


cond = dataset_62920061_condition_df
endo_diag = dataset_59028894_condition_df


# In[28]:


# Get date of birth for all person_ids in endo dataframe
DATASET = os.environ["WORKSPACE_CDR"]

dob_df1 = pd.read_gbq(f'''
SELECT 
    person_id,
    DATE(birth_datetime) as date_of_birth
FROM `{DATASET}.person`
WHERE person_id IN (
    SELECT DISTINCT person_id 
    FROM `{DATASET}.condition_occurrence`
    WHERE person_id IN ({', '.join(map(str, endo_diag['person_id'].unique()))})
)
''')


endo_diag = endo_diag.merge(dob_df1, on='person_id', how='left')


# In[29]:


cond=cond.rename(columns={'condition_start_datetime':'condition_start_date', 'standard_concept_name':'condition'})


# In[30]:


endo_diag=endo_diag.rename(columns={'condition_start_datetime':'diagnosis_date', 'standard_concept_name':'endometriosis'})


# In[31]:


diag_dates = (endo_diag.groupby("person_id", as_index=False)["diagnosis_date"].min())
dob = endo_diag[['person_id', 'date_of_birth']].drop_duplicates()
diag_dates = diag_dates.merge(dob, on='person_id', how='left')


# In[32]:


# merge diag dates with conditions
cond = cond.merge(diag_dates, on="person_id", how="left")


# In[33]:


# ----- ONLY KEEP DATA PRIOR TO DIAGNOSIS DATE -----


# In[34]:


cond = cond[cond["condition_start_date"] < cond["diagnosis_date"]]


# In[35]:


# ----- GROUPING CONDITIONS -----


# In[36]:


# Apply condition mapping to case data
mask1 = cond['condition'].isin(condition_mapping.keys())
cond_filtered = cond[mask1].copy()
cond_filtered['condition_category'] = cond_filtered['condition'].map(condition_mapping)

print(f"Original rows: {len(cond)}")
print(f"Filtered rows: {len(cond_filtered)}")
print(f"Reduced to {cond_filtered['condition_category'].nunique()} condition categories")


# In[38]:


# make new Age variable for age at diagnosis date 
cond_filtered['diagnosis_date'] = pd.to_datetime(cond_filtered['diagnosis_date']).dt.tz_localize(None)
cond_filtered['date_of_birth'] = pd.to_datetime(cond_filtered['date_of_birth']).dt.tz_localize(None)
cond_filtered['Age'] = ((cond_filtered['diagnosis_date'] - cond_filtered['date_of_birth']).dt.days / 365.25).astype(int)


# In[39]:


# new conditions df with only relevant vars 
case_conditions = cond_filtered[['person_id', 'Age', 'condition_category']].copy()


# In[40]:


# age distribution in conditions 
case_conditions[['person_id', 'Age']].drop_duplicates()['Age'].hist(bins=30)


# In[41]:


# rename column
case_conditions = case_conditions.rename(columns={'condition_category': 'Condition'})


# In[42]:


# ---------- CONVERTING TO WIDE & DUMMY CODING ----------


# In[43]:


# create df for binary conditions
import pandas as pd
cond_binary = pd.crosstab(
    index=case_conditions['person_id'], 
    columns=case_conditions['Condition']
).reset_index()


# In[44]:


# 1 = presence, 0 = absence
cond_cols = [col for col in cond_binary.columns if col != 'person_id']
cond_binary[cond_cols] = (cond_binary[cond_cols] > 0).astype(int)


# In[45]:


# add age back
age1 = case_conditions[['person_id', 'Age']].drop_duplicates()
cond_binary = cond_binary.merge(age1, on='person_id', how='left')


# In[46]:


# merge datasets 
case_df = cond_binary
case_df['endometriosis']=1


# In[47]:


print(f"Total participants: {len(case_df)}")


# In[48]:


# ------------------ FINAL MERGE CASE & CONTROL DATA ----------------------------


# In[49]:


df = pd.concat([ctrl_df, case_df], ignore_index=True, sort=False)


# In[50]:


print(f"Total participants: {len(df)}")


# In[51]:


# count number of NAs 
df.isna().sum()


# In[52]:


# for now lets remove insomnia and anorectal_pain since they have a lot of NAs
# also remove person_id - don't need it anymore
df1 = df.copy()
df1.drop(columns=['person_id', 'insomnia', 'anorectal_pain'], inplace=True)


# In[55]:


# ------ Conditions need further grouping to reduce sparsity -----


# In[56]:


# drop hyperthyroidism and abdominal_bloating as they have very low counts and cannot be logically grouped
df1.drop(columns=['hyperthyroidism', 'abdominal_bloating'], inplace=True)


# In[57]:


# new variable for any autoimmune disease 
df1['autoimmune_disease'] = (df1['celiac_disease'] | df1['multiple_sclerosis'] | df1['inflammatory_bowel_disease']
                             | df1['hashimoto'] | df1['SLE'] | df1['psoriasis'] | df1['rheumatoid_arthritis'])


# In[58]:


# drop the old autoimmune cols 
df1.drop(columns=['celiac_disease', 'multiple_sclerosis', 'inflammatory_bowel_disease', 'hashimoto', 'SLE', 
                  'psoriasis', 'rheumatoid_arthritis'], inplace=True)


# In[59]:


# combine urologic conditions
df1['urologic_other'] = (df1['bladder_pain'] | df1['pelvic_floor_dysfunction'] | df1['chronic_UTIs'] 
                         | df1['chronic_interstitial_cystitis'] | df1['overactive_bladder'])
df1.drop(columns=['bladder_pain', 'pelvic_floor_dysfunction', 'chronic_UTIs', 'chronic_interstitial_cystitis',
                 'overactive_bladder'], inplace=True)


# In[60]:


# combine pms and pmdd
df1['premenstrual_disorder'] = df1['pmdd'] | df1['pms']
df1.drop(columns=['pmdd', 'pms'], inplace=True)


# In[61]:


# combine hyperlipidemia cols
df1['hyperlipidemia '] = df1['hyperlipidemia_triglycerides'] | df1['hyperlipidemia_cholesterol']
df1.drop(columns=['hyperlipidemia_triglycerides', 'hyperlipidemia_cholesterol'], inplace=True)


# In[62]:


# combine adenomyosis and pelvic_congestion_syndrome
df1['other_chronic_pelvic_pain_disorders'] = df1['adenomyosis'] | df1['pelvic_congestion_syndrome']
df1.drop(columns=['adenomyosis', 'pelvic_congestion_syndrome'], inplace=True)


# In[63]:


# combine menstrual cycle disorders
df1['menstrual_cycle_disorder'] = (df1['amenorrhea'] | df1['general_disorder_of_menstruation'] 
                                   | df1['irregular_menstrual_cycle'])
df1.drop(columns=['amenorrhea', 'general_disorder_of_menstruation', 'irregular_menstrual_cycle'], inplace=True)


# In[64]:


# create clusters and total count variables 
pain_cols = ['pelvic_pain', 'general_abdominal_pain', 'localized_abdominal_pain',
    'low_back_pain', 'general_back_pain', 'thoracic_back_pain',
    'dyspareunia', 'ovarian_pain', 'chronic_pain', 'epigastric_pain', 'fibromyalgia']
gi_cols = ['irritable_bowel_syndrome', 'GERD', 'chronic_constipation', 
           'functional_GI_pain', 'epigastric_pain']
menstrual_cols = ['dysmenorrhea', 'heavy_menstrual_bleeding', 'light_menstrual_bleeding',
    'irregular_menstrual_bleeding', 'abnormal_uterine_bleeding', 
    'premenstrual_disorder', 'menstrual_cycle_disorder']

df1['pain_score'] = df1[pain_cols].sum(axis=1)
df1['gi_score'] = df1[gi_cols].sum(axis=1)
df1['menstrual_score'] = df1[menstrual_cols].sum(axis=1)

binary_cols = [c for c in df1.columns if c not in ['Age', 'endometriosis', 'pain_score', 
                                                   'gi_score', 'menstrual_score']]
df1['global_comorbidity_count'] = df1[binary_cols].sum(axis=1)


# In[66]:


# ------------ EDA ----------------


# In[67]:


df1.shape


# In[68]:


# N = 3054 (1175 cases, 1879 controls)
# 58 predictors


# In[69]:


import numpy as np
import matplotlib.pyplot as plt

y = "endometriosis"

# use all binary predictors 
X = df1.drop(columns=[y, "Age", 'pain_score', 'gi_score', 'menstrual_score', 'global_comorbidity_count'], errors="ignore")

# prevalence of 1s in each group
prev = X.groupby(df1[y]).mean().T

p = prev.shape[0]
ncols = 6
nrows = int(np.ceil(p / ncols))

fig, ax = plt.subplots(nrows, ncols, figsize=(2.2*ncols, 1.9*nrows), sharey=True)
ax = ax.ravel()

for i, feat in enumerate(prev.index):
    vals = [prev.loc[feat, 0], prev.loc[feat, 1]]

    bars = ax[i].bar(
        ["Control", "Case"],
        vals,
        color=["tab:blue", "tab:orange"]  
    )

    ax[i].set_title(feat, fontsize=8)
    ax[i].set_ylim(0, 0.60)  

    # label bars as percentages
    ax[i].bar_label(
        bars,
        labels=[f"{vals[0]*100:.0f}%", f"{vals[1]*100:.0f}%"],
        padding=1,
        fontsize=7
    )

    ax[i].tick_params(axis="x", labelrotation=45)

# turn off any empty panels
for j in range(i + 1, len(ax)):
    ax[j].axis("off")

plt.tight_layout()
plt.show()


# In[70]:


# look at numeric features by group
df1.groupby('endometriosis')['Age'].describe()


# In[71]:


df1.groupby('endometriosis')['pain_score'].describe()


# In[72]:


df1.groupby('endometriosis')['gi_score'].describe()


# In[73]:


df1.groupby('endometriosis')['menstrual_score'].describe()


# In[74]:


df1.groupby('endometriosis')['menstrual_score'].describe()


# In[75]:


df1.groupby('endometriosis')['global_comorbidity_count'].describe()


# In[76]:


# correlation between predictors
import seaborn as sns
df_corr = df1.copy()
df_corr.drop(columns=['endometriosis', 'pain_score', 'gi_score', 'menstrual_score', 
                      'global_comorbidity_count'], inplace=True)
corr_matrix = df_corr.corr()
mask = np.triu(np.ones_like(corr_matrix, dtype=bool))  

plt.figure(figsize=(14, 12))
sns.heatmap(corr_matrix, mask=mask, cmap='coolwarm', center=0, square=True,
            annot=False, cbar_kws={"shrink": 0.7})
plt.xticks(rotation=90, fontsize=7)
plt.yticks(fontsize=7)
plt.title("Correlation Heatmap")
plt.tight_layout()
plt.show()


# In[77]:


# top 10 correlated features
corr = df_corr.corr().abs()

top = (corr.where(np.triu(np.ones(corr.shape), k=1).astype(bool))
           .stack()
           .sort_values(ascending=False)
           .head(10))
top


# In[78]:


# ---------------------- ML PIPELINE -------------------------------


# In[79]:


# make copy of dataset
df2 = df1.copy()


# In[80]:


# Split features and outcome
X = df2.drop(columns=['endometriosis'])
y = df2['endometriosis']


# In[81]:


# Split into test & train sets 
from sklearn.model_selection import train_test_split
X_train, X_test, y_train, y_test = train_test_split(X, y, test_size = 0.20, random_state = 123, stratify=y)


# In[82]:


# scale data
from sklearn.preprocessing import StandardScaler
scaler = StandardScaler()
X_train_scaled = scaler.fit_transform(X_train)
X_test_scaled = scaler.transform(X_test)


# In[85]:


import numpy as np
import pandas as pd

from sklearn.linear_model import LogisticRegression
from sklearn.ensemble import (
    RandomForestClassifier,
    ExtraTreesClassifier,
    GradientBoostingClassifier,
    HistGradientBoostingClassifier,
    AdaBoostClassifier
)
from sklearn.svm import SVC
from sklearn.model_selection import GridSearchCV
from sklearn.metrics import (
    accuracy_score, roc_auc_score, precision_score, recall_score, f1_score
)

SEED = 123

# ----- models + grids -----
model_params = {
    "LogReg (L1)": {
        "model": LogisticRegression(max_iter=2000, random_state=SEED, solver="liblinear", penalty="l1"),
        "params": {"C": [0.01, 0.1, 1.0], "fit_intercept": [True, False]}
    },
    "LogReg (L2)": {
        "model": LogisticRegression(max_iter=2000, random_state=SEED, solver="liblinear", penalty="l2"),
        "params": {"C": [0.01, 0.1, 1.0], "fit_intercept": [True, False]}
    },
    "LogReg (ElasticNet)": {
        "model": LogisticRegression(max_iter=3000, random_state=SEED, solver="saga", penalty="elasticnet"),
        "params": {"C": [0.01, 0.1, 1.0], "l1_ratio": [0.2, 0.5, 0.8], "fit_intercept": [True, False]}
    },
    "Random Forest": {
        "model": RandomForestClassifier(random_state=SEED),
        "params": {"n_estimators": [200, 500], "max_depth": [None, 5, 10],
                   "min_samples_split": [2, 5], "min_samples_leaf": [1, 3]}
    },
    "Extra Trees": {
        "model": ExtraTreesClassifier(random_state=SEED),
        "params": {"n_estimators": [200, 500], "max_depth": [None, 5, 10],
                   "min_samples_split": [2, 5], "min_samples_leaf": [1, 3],
                   "max_features": ["sqrt", "log2", None]}
    },
    "Gradient Boosting": {
        "model": GradientBoostingClassifier(random_state=SEED),
        "params": {"n_estimators": [200, 400], "learning_rate": [0.01, 0.05],
                   "max_depth": [2, 3], "min_samples_leaf": [1, 3],
                   "max_features": ["sqrt", "log2", None]}
    },
    "HistGradientBoosting": {
        "model": HistGradientBoostingClassifier(random_state=SEED),
        "params": {"max_iter": [200, 400], "learning_rate": [0.01, 0.05],
                   "max_depth": [3, 5], "min_samples_leaf": [20, 50]}
    },
    "AdaBoost": {
        "model": AdaBoostClassifier(random_state=SEED),
        "params": {"n_estimators": [200, 400], "learning_rate": [0.01, 0.1, 0.5]}
    },
    "SVM (linear)": {
        "model": SVC(kernel="linear", probability=True, random_state=SEED),
        "params": {"C": [0.01, 0.1, 1.0]}
    },
    "SVM (rbf)": {
        "model": SVC(kernel="rbf", probability=True, random_state=SEED),
        "params": {"C": [0.01, 0.1, 1.0], "gamma": ["scale", "auto"]}
    }
}

# tune threshold  
THRESHOLDS = np.linspace(0.05, 0.95, 19)

results = []

for name, mp in model_params.items():
    print(f"\nTuning {name}...")
    grid = GridSearchCV(mp["model"], mp["params"], cv=5, n_jobs=-1, scoring="roc_auc", verbose=1)
    grid.fit(X_train_scaled, y_train)

    best_model = grid.best_estimator_
    print(f"Best params for {name}: {grid.best_params_}")

    # probabilities for AUC + thresholding
    p_train = best_model.predict_proba(X_train_scaled)[:, 1]
    p_test  = best_model.predict_proba(X_test_scaled)[:, 1]

    # pick threshold that maximizes F1
    f1s = [f1_score(y_train, (p_train >= t).astype(int), zero_division=0) for t in THRESHOLDS]
    best_t = THRESHOLDS[int(np.argmax(f1s))]

    # predictions using chosen threshold 
    y_pred_train = (p_train >= best_t).astype(int)
    y_pred_test  = (p_test  >= best_t).astype(int)

    # metrics
    train_acc = round(accuracy_score(y_train, y_pred_train), 4)
    test_acc  = round(accuracy_score(y_test, y_pred_test), 4)
    train_precision = round(precision_score(y_train, y_pred_train, zero_division=0), 4)
    test_precision  = round(precision_score(y_test, y_pred_test, zero_division=0), 4)
    train_recall = round(recall_score(y_train, y_pred_train, zero_division=0), 4)
    test_recall  = round(recall_score(y_test, y_pred_test, zero_division=0), 4)
    train_f1 = round(f1_score(y_train, y_pred_train, zero_division=0), 4)
    test_f1  = round(f1_score(y_test, y_pred_test, zero_division=0), 4)

    auc_train = round(roc_auc_score(y_train, p_train), 4)
    auc_test  = round(roc_auc_score(y_test,  p_test), 4)

    results.append({
        "Model": name,
        "Best Params": grid.best_params_,
        "Threshold (train F1)": round(float(best_t), 2),
        "Test Pred +": int(y_pred_test.sum()),
        "Train Accuracy": train_acc,
        "Test Accuracy": test_acc,
        "Train Precision": train_precision,
        "Test Precision": test_precision,
        "Train Recall": train_recall,
        "Test Recall": test_recall,
        "Train F1": train_f1,
        "Test F1": test_f1,
        "Train AUC": auc_train,
        "Test AUC": auc_test
    })

results_df = pd.DataFrame(results).sort_values("Test AUC", ascending=False)
results_df


# In[ ]:




