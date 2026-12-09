select 
    aar_kvartal_besk_kort
    --,kvartal
    --navarende_fylke_nr_navn
    ,navarende_fylke_nr_navn
    --,kjonn_flertall_besk
    ,sum(kontantstotte_antall_mottakere) as kontantstotte_antall_mottakere
from OBT_FA_KONTANTSTOTTE_KVARTAL_PREPUB
group by aar_kvartal_besk_kort --navarende_fylke_nr_navn
--,kvartal
,navarende_fylke_nr_navn
--,kjonn_flertall_besk
