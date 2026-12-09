select 
    aar_kvartal_besk_kort
    --,kvartal
    --navarende_fylke_nr_navn
    ,alder_gruppe_familie
    --,ti_aar_gruppe_besk
    ,kjonn_flertall_besk
    ,sum(kontantstotte_antall_mottakere) as kontantstotte_antall_mottakere
from OBT_FA_KONTANTSTOTTE_KVARTAL_PREPUB
group by aar_kvartal_besk_kort --navarende_fylke_nr_navn
--,kvartal
,alder_gruppe_familie
--,ti_aar_gruppe_besk
, kjonn_flertall_besk
